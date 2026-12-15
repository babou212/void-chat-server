package org.voidchat.common.idempotency

import arrow.core.left
import arrow.core.right
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.observation.ObservationRegistry
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.r2dbc.core.DatabaseClient
import org.springframework.r2dbc.core.await
import org.springframework.r2dbc.core.awaitSingle
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.springframework.transaction.ReactiveTransactionManager
import org.springframework.transaction.reactive.TransactionalOperator
import org.voidchat.common.kafka.CONSUMER_TEST_MIGRATIONS
import org.voidchat.common.kafka.ConsumerTestApplication
import org.voidchat.common.kafka.NO_OUTBOX_RELAY
import org.voidchat.common.kafka.effects
import org.voidchat.common.kafka.insertEffect
import org.voidchat.common.outbox.running
import org.voidchat.common.testing.SteppingClock
import org.voidchat.common.testing.TestInfra
import org.voidchat.common.testing.eventually
import java.time.Duration
import java.time.Instant
import java.util.UUID
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.seconds

/** ProcessedEvents and its pruning, against Postgres. Each test uses its own consumer name and pings. */
@SpringBootTest(classes = [ConsumerTestApplication::class], properties = [CONSUMER_TEST_MIGRATIONS, NO_OUTBOX_RELAY])
class ProcessedEventsTest
    @Autowired
    constructor(
        private val db: DatabaseClient,
        private val meters: MeterRegistry,
        private val observations: ObservationRegistry,
        transactionManager: ReactiveTransactionManager,
    ) {
        private val transactions = TransactionalOperator.create(transactionManager)
        private val telemetry = IdempotencyTelemetry(meters, observations)

        @Test
        fun `the block runs the first time an event comes, and not when it comes again`() =
            runBlocking<Unit> {
                val processed = processedEvents("once")
                val eventId = UUID.randomUUID()
                val runs = AtomicInteger()

                val outcomes =
                    (1..2).map {
                        processed.once<Nothing>(eventId) {
                            runs.incrementAndGet()
                            db.insertEffect(eventId, 11)
                        }
                    }

                assertEquals(listOf(Unit.right(), Unit.right()), outcomes)
                assertEquals(1, runs.get())
                assertEquals(1L, db.effects(11))
                assertEquals(1.0, meters.counter(IdempotencyTelemetry.DUPLICATES, "consumer", "once").count())
            }

        @Test
        fun `another consumer applies the same event on its own`() =
            runBlocking<Unit> {
                val eventId = UUID.randomUUID()

                listOf("first-consumer", "second-consumer").forEach { consumer ->
                    processedEvents(consumer).once<Nothing>(eventId) { db.insertEffect(eventId, 12) }
                }

                assertEquals(2L, db.effects(12))
            }

        @Test
        fun `a block that raises rolls back its effect and leaves the event to be applied later`() =
            runBlocking<Unit> {
                val processed = processedEvents("raising")
                val eventId = UUID.randomUUID()

                val refused =
                    processed.once(eventId) {
                        db.insertEffect(eventId, 13)
                        raise("not yet")
                    }
                val later = processed.once<String>(eventId) { db.insertEffect(eventId, 13) }

                assertEquals("not yet".left(), refused)
                assertEquals(Unit.right(), later)
                assertEquals(1L, db.effects(13))
            }

        @Test
        fun `a block that throws rolls back its effect and the record, and the exception propagates`() =
            runBlocking<Unit> {
                val processed = processedEvents("throwing")
                val eventId = UUID.randomUUID()

                assertFailsWith<IllegalStateException> {
                    processed.once<Nothing>(eventId) {
                        db.insertEffect(eventId, 14)
                        error("connection lost")
                    }
                }

                assertEquals(0L, db.effects(14))
                assertEquals(0L, db.processedRows("throwing"))
            }

        @Test
        fun `pruning deletes the events recorded before the cutoff, in batches, and keeps the rest`() =
            runBlocking<Unit> {
                val now = Instant.parse("2026-12-15T12:00:00Z")
                (1..5).forEach { db.recordProcessedAt("pruning", now - Duration.ofDays(8)) }
                (1..2).forEach { db.recordProcessedAt("pruning", now - Duration.ofDays(6)) }

                val deleted = db.pruneProcessedEvents(pruneCutoff(now, Duration.ofDays(7)), batchSize = 2)

                assertEquals(5L, deleted)
                assertEquals(2L, db.processedRows("pruning"))
            }

        @Test
        fun `the pruner deletes what is past retention at start and then every interval, and counts it`() =
            runBlocking<Unit> {
                val clock = SteppingClock(start = Instant.parse("2030-01-01T00:00:00Z"))
                val settings = IdempotencyProperties(pruneInterval = Duration.ofMillis(100))
                val pruner = ProcessedEventsPruner(db, settings, telemetry, clock)
                val prunedBefore = meters.counter("voidchat.idempotency.pruned").count()
                db.recordProcessedAt("pruner", clock.peek() - Duration.ofDays(8))
                db.recordProcessedAt("pruner", clock.peek() - Duration.ofDays(1))

                pruner.running {
                    assertTrue(eventually(10.seconds) { db.processedRows("pruner") == 1L }, "The pruner did not run at start")
                    clock.advance(7.seconds * 86_400)
                    assertTrue(eventually(10.seconds) { db.processedRows("pruner") == 0L }, "The pruner did not run again")
                }

                assertTrue(meters.counter("voidchat.idempotency.pruned").count() >= prunedBefore + 2)
                assertTrue((meters.find(IdempotencyTelemetry.PRUNE_OBSERVATION).timer()?.count() ?: 0) >= 2)
            }

        private fun processedEvents(consumer: String) = ProcessedEvents(db, transactions, consumer, telemetry)

        private suspend fun DatabaseClient.recordProcessedAt(
            consumer: String,
            processedAt: Instant,
        ) = sql("INSERT INTO processed_events (consumer, event_id, processed_at) VALUES (:consumer, :eventId, :processedAt)")
            .bind("consumer", consumer)
            .bind("eventId", UUID.randomUUID())
            .bind("processedAt", processedAt)
            .await()

        private suspend fun DatabaseClient.processedRows(consumer: String): Long =
            sql("SELECT count(*) AS n FROM processed_events WHERE consumer = :consumer")
                .bind("consumer", consumer)
                .map { row -> checkNotNull(row.get("n", Long::class.javaObjectType)) }
                .awaitSingle()

        companion object {
            @JvmStatic
            @DynamicPropertySource
            fun infra(registry: DynamicPropertyRegistry) = TestInfra.register(registry, database = "processed_events")
        }
    }
