package org.voidchat.common.outbox

import arrow.core.right
import io.micrometer.core.instrument.MeterRegistry
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestReporter
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.r2dbc.core.DatabaseClient
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.springframework.transaction.ReactiveTransactionManager
import org.springframework.transaction.reactive.TransactionalOperator
import org.springframework.transaction.reactive.executeAndAwait
import org.voidchat.common.events.EventHeaders
import org.voidchat.common.testing.KafkaProbe
import org.voidchat.common.testing.TestInfra
import org.voidchat.common.testing.eventually
import org.voidchat.common.testing.whilePaused
import org.voidchat.proto.canary.v1.CanaryEvent
import java.time.Clock
import java.util.UUID
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.seconds

/** The relay of a service, against real Postgres and Kafka. Each test publishes to a topic of its own. */
@SpringBootTest(classes = [OutboxTestApplication::class], properties = [OUTBOX_TEST_MIGRATIONS])
class OutboxRelayTest
    @Autowired
    constructor(
        private val db: DatabaseClient,
        private val meters: MeterRegistry,
        transactionManager: ReactiveTransactionManager,
    ) {
        private val transactions = TransactionalOperator.create(transactionManager)
        private val clock = Clock.systemUTC()

        @Test
        fun `a committed append is published once with its key, payload and a version-7 event id, and its row is gone within 5 s`() =
            runBlocking<Unit> {
                KafkaProbe().use { probe ->
                    val topic = probe.newTopic("committed")
                    val key = "channel-1".encodeToByteArray()
                    val event = pinged(1)
                    val publishedBefore = meters.counter("voidchat.outbox.published").count()

                    val eventId = transactions.executeAndAwait { db.appendOutbox(topic, key, event) }
                    val committedAt = clock.instant()

                    assertTrue(eventually(5.seconds) { db.outboxRows(topic) == 0L }, "The row is still there 5 s after the commit")
                    val records = probe.collect(topic, timeout = 3.seconds)
                    assertEquals(1, records.size, "Expected one record, got ${records.size}")
                    val record = records.single()
                    assertContentEquals(key, record.key())
                    assertEquals(event, CanaryEvent.parseFrom(record.value()))
                    assertEquals(7, eventId.version())
                    assertEquals(eventId.right(), EventHeaders.decodeEventId(record.headers().lastHeader(EventHeaders.EVENT_ID)?.value()))
                    val occurredAt =
                        EventHeaders.decodeOccurredAt(record.headers().lastHeader(EventHeaders.OCCURRED_AT)?.value()).getOrNull()
                    assertNotNull(occurredAt)
                    assertFalse(occurredAt.isAfter(committedAt), "occurred-at $occurredAt is after the commit at $committedAt")
                    // Telemetry: the record was counted, and the batch observed.
                    assertTrue(meters.counter("voidchat.outbox.published").count() > publishedBefore)
                    assertTrue((meters.find(OutboxTelemetry.OBSERVATION).timer()?.count() ?: 0) > 0)
                }
            }

        @Test
        fun `the backlog counts the rows waiting and how long the oldest has waited`() =
            runBlocking<Unit> {
                val later = clock.instant().plusSeconds(5)

                // Read inside the appending transaction, where the relay cannot take the rows, and rolled back: the
                // topics do not exist.
                val backlog =
                    transactions.executeAndAwait { transaction ->
                        db.appendOutbox("backlog-${UUID.randomUUID()}", null, pinged(1))
                        db.appendOutbox("backlog-${UUID.randomUUID()}", null, pinged(2))
                        db.readOutboxBacklog { later }.also { transaction.setRollbackOnly() }
                    }

                assertTrue(backlog.rows >= 2, "Expected at least the 2 rows appended, got ${backlog.rows}")
                // The rows' age is measured from Postgres's clock, which may be a little ahead of this one.
                assertTrue(backlog.oldestAge >= java.time.Duration.ofSeconds(4), "Expected an age of about 5 s, got ${backlog.oldestAge}")
            }

        @Test
        fun `a rolled-back transaction publishes nothing`() =
            runBlocking<Unit> {
                KafkaProbe().use { probe ->
                    val topic = probe.newTopic("rolled-back")

                    assertFailsWith<Rollback> {
                        transactions.executeAndAwait {
                            db.appendOutbox(topic, null, pinged(1))
                            throw Rollback()
                        }
                    }
                    // Once this later append is out, the relay has had its chance to publish the first one.
                    transactions.executeAndAwait { db.appendOutbox(topic, null, pinged(2)) }

                    assertTrue(eventually(5.seconds) { db.outboxRows(topic) == 0L })
                    assertEquals(listOf(2L), probe.collect(topic, timeout = 3.seconds).map { it.pingedId() })
                }
            }

        @Test
        fun `200 sequential appends with one key are consumed in order`() =
            runBlocking<Unit> {
                KafkaProbe().use { probe ->
                    val topic = probe.newTopic("ordered", partitions = 3)
                    val entity = db.newEntity()
                    val key = entity.toString().encodeToByteArray()

                    (1..200).forEach { _ ->
                        transactions.executeAndAwait {
                            // As a service does it: the change takes the entity's row lock, then the event is appended.
                            val version = db.bumpVersion(entity)
                            db.appendOutbox(topic, key, pinged(version))
                        }
                    }

                    val records = probe.collect(topic, timeout = 30.seconds, atLeast = 200)
                    assertEquals((1L..200L).toList(), records.map { it.pingedId() })
                }
            }

        @Test
        fun `a burst of commits wakes the leader without costing it its connection`() =
            runBlocking<Unit> {
                KafkaProbe().use { probe ->
                    val topic = probe.newTopic("burst", partitions = 3)
                    val connectionFailures = { meters.counter("voidchat.outbox.failures", "reason", "connection").count() }
                    val failuresBefore = connectionFailures()

                    // Each its own transaction, so each its own notification, arriving faster than the relay drains.
                    (1L..500L)
                        .map { id -> async { transactions.executeAndAwait { db.appendOutbox(topic, null, pinged(id)) } } }
                        .awaitAll()

                    assertTrue(eventually(10.seconds) { db.outboxRows(topic) == 0L })
                    assertEquals(
                        (1L..500L).toSet(),
                        probe.collect(topic, timeout = 10.seconds, atLeast = 500).map { it.pingedId() }.toSet(),
                    )
                    assertEquals(failuresBefore, connectionFailures(), "The leader lost its connection during the burst")
                }
            }

        @Test
        fun `with Kafka paused a committed row stays in the table, and after Kafka resumes it is published exactly once`() =
            runBlocking<Unit> {
                KafkaProbe().use { probe ->
                    val topic = probe.newTopic("paused")

                    whilePaused(TestInfra.kafka) {
                        transactions.executeAndAwait { db.appendOutbox(topic, null, pinged(1)) }
                        delay(3.seconds)
                        assertEquals(1L, db.outboxRows(topic), "The row left the outbox while Kafka was paused")
                    }

                    assertTrue(eventually(60.seconds) { db.outboxRows(topic) == 0L }, "The row is still there a minute after Kafka resumed")
                    assertEquals(listOf(1L), probe.collect(topic, timeout = 5.seconds).map { it.pingedId() })
                }
            }

        @Test
        fun `the median commit-to-publish time is under 20 ms`(reporter: TestReporter) =
            runBlocking<Unit> {
                KafkaProbe().use { probe ->
                    val topic = probe.newTopic("latency")
                    // The first record to a new topic waits for the topic's metadata; it is not measured.
                    transactions.executeAndAwait { db.appendOutbox(topic, null, pinged(0)) }
                    assertTrue(eventually(10.seconds) { db.outboxRows(topic) == 0L })

                    val committedAt =
                        (1L..100L).associateWith { id ->
                            transactions.executeAndAwait { db.appendOutbox(topic, null, pinged(id)) }
                            val committed = clock.millis()
                            // One at a time, so each record is measured on its own wake-up.
                            assertTrue(eventually(5.seconds) { db.outboxRows(topic) == 0L })
                            committed
                        }

                    // The record timestamp is set by the relay's producer when it sends the record.
                    val latencies =
                        probe
                            .collect(topic, timeout = 20.seconds, atLeast = 101)
                            .filter { it.pingedId() != 0L }
                            .map { it.timestamp() - committedAt.getValue(it.pingedId()) }
                            .sorted()
                    assertEquals(100, latencies.size)
                    val median = latencies[latencies.size / 2]
                    reporter.publishEntry("commit-to-publish median ms", median.toString())
                    reporter.publishEntry("commit-to-publish p90 ms", latencies[latencies.size * 9 / 10].toString())
                    assertTrue(median < 20, "Median commit-to-publish time was $median ms")
                }
            }

        private class Rollback : RuntimeException("rolled back on purpose")

        companion object {
            @JvmStatic
            @DynamicPropertySource
            fun infra(registry: DynamicPropertyRegistry) = TestInfra.register(registry, database = "outbox_relay")
        }
    }
