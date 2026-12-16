package org.voidchat.mvcsample

import arrow.core.right
import com.google.protobuf.StringValue
import io.micrometer.observation.Observation
import io.micrometer.observation.ObservationRegistry
import kotlinx.coroutines.runBlocking
import org.postgresql.PGConnection
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.springframework.transaction.PlatformTransactionManager
import org.springframework.transaction.support.TransactionTemplate
import org.voidchat.common.events.EventHeaders
import org.voidchat.common.observability.TRACE_PARENT_HEADER
import org.voidchat.common.observability.currentTraceParent
import org.voidchat.common.observability.parseTraceParent
import org.voidchat.common.outbox.appendOutbox
import org.voidchat.common.testing.KafkaProbe
import org.voidchat.common.testing.ProbeRecord
import org.voidchat.common.testing.TestInfra
import org.voidchat.common.testing.eventually
import org.voidchat.common.testing.jdbcUrl
import java.sql.DriverManager
import java.util.UUID
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNotNull
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.seconds

/**
 * The outbox appended over JDBC, in the caller's JDBC transaction, and published by the unchanged relay, which reads
 * the table over the sample's own R2DBC pool. Each test publishes to a topic of its own.
 */
@SpringBootTest(classes = [MvcSampleApplication::class])
class JdbcOutboxTest
    @Autowired
    constructor(
        private val jdbc: JdbcClient,
        private val observations: ObservationRegistry,
        transactionManager: PlatformTransactionManager,
    ) {
        private val transactions = TransactionTemplate(transactionManager)

        @Test
        fun `an append inside a span stores its traceparent, and the record continues that trace`() {
            KafkaProbe().use { probe ->
                val topic = probe.newTopic("traced")
                val request = Observation.start("test.request", observations)
                val (appendedIn, stored) =
                    request.openScope().use {
                        currentTraceParent() to
                            transactions.execute {
                                val eventId = jdbc.appendOutbox(topic, null, event("traced"))
                                jdbc
                                    .sql("SELECT trace_parent FROM outbox WHERE event_id = :eventId")
                                    .param("eventId", eventId)
                                    .query(String::class.java)
                                    .optional()
                                    .orElse(null)
                            }
                    }
                request.stop()

                val appended = assertNotNull(parseTraceParent(assertNotNull(appendedIn)).getOrNull())
                assertEquals(appendedIn, stored)
                val record = probe.collect(topic, timeout = 10.seconds, atLeast = 1).single()
                val header = assertNotNull(record.headers().lastHeader(TRACE_PARENT_HEADER)).value().decodeToString()
                assertEquals(appended.traceId, parseTraceParent(header).getOrNull()?.traceId)
            }
        }

        @Test
        fun `a committed JDBC transaction publishes its event exactly once`() {
            KafkaProbe().use { probe ->
                val topic = probe.newTopic("committed")
                val key = "thing-1".encodeToByteArray()

                val eventId = checkNotNull(transactions.execute { jdbc.appendOutbox(topic, key, event("created")) })

                val records = probe.collect(topic, timeout = 10.seconds, atLeast = 1)
                assertEquals(1, records.size, "Expected one record, got ${records.size}")
                val record = records.single()
                assertContentEquals(key, record.key())
                assertEquals(event("created"), StringValue.parseFrom(record.value()))
                assertEquals(eventId.right(), EventHeaders.decodeEventId(record.headers().lastHeader(EventHeaders.EVENT_ID)?.value()))
                assertTrue(runBlocking { eventually(5.seconds) { outboxRows(topic) == 0L } }, "The row is still there 5 s later")

                // A second relay cycle: once a later event is out, the relay has read the table again since.
                val later = probe.newTopic("later")
                transactions.execute { jdbc.appendOutbox(later, null, event("later")) }
                assertEquals(1, probe.collect(later, timeout = 10.seconds, atLeast = 1).size)
                assertEquals(listOf("created"), probe.collect(topic, timeout = 2.seconds).map { it.text() })
            }
        }

        @Test
        fun `a rolled-back JDBC transaction publishes nothing`() {
            KafkaProbe().use { probe ->
                val topic = probe.newTopic("rolled-back")

                assertFailsWith<Rollback> {
                    transactions.execute {
                        jdbc.appendOutbox(topic, null, event("rolled back"))
                        throw Rollback()
                    }
                }
                // Once this later append is out, the relay has had its chance to publish the first one.
                transactions.execute { jdbc.appendOutbox(topic, null, event("committed")) }

                assertEquals(listOf("committed"), probe.collect(topic, timeout = 10.seconds, atLeast = 1).map { it.text() })
                assertTrue(runBlocking { eventually(5.seconds) { outboxRows(topic) == 0L } })
                assertEquals(listOf("committed"), probe.collect(topic, timeout = 2.seconds).map { it.text() })
            }
        }

        @Test
        fun `an append notifies the outbox channel when its transaction commits, and not when it rolls back`() {
            val topic = KafkaProbe().use { it.newTopic("notified") }
            listening { notifications ->
                assertFailsWith<Rollback> {
                    transactions.execute {
                        jdbc.appendOutbox(topic, null, event("rolled back"))
                        throw Rollback()
                    }
                }
                assertEquals(emptyList(), notifications())

                // The payload overload, with bytes serialized elsewhere.
                transactions.execute { jdbc.appendOutbox(topic, null, event("committed").toByteArray()) }
                assertEquals(listOf("outbox"), notifications())
            }
        }

        private fun outboxRows(topic: String): Long =
            jdbc
                .sql("SELECT count(*) FROM outbox WHERE topic = :topic")
                .param("topic", topic)
                .query(Long::class.java)
                .single()

        /** Runs [block] while a connection of its own LISTENs to the outbox channel; it reads what arrived within a second. */
        private fun <T> listening(block: (notifications: () -> List<String>) -> T): T =
            TestInfra.endpoints
                .let { endpoints ->
                    DriverManager.getConnection(endpoints.jdbcUrl(DATABASE), endpoints.postgresUser, endpoints.postgresPassword)
                }.use { connection ->
                    connection.createStatement().use { it.execute("LISTEN outbox") }
                    val listener = connection.unwrap(PGConnection::class.java)
                    block { listener.getNotifications(NOTIFICATION_WAIT_MS).orEmpty().map { it.name } }
                }

        private class Rollback : RuntimeException()

        companion object {
            private const val NOTIFICATION_WAIT_MS = 1000

            @DynamicPropertySource
            @JvmStatic
            fun infra(registry: DynamicPropertyRegistry) = registerInfra(registry)
        }
    }

private fun event(text: String): StringValue = StringValue.of(text)

private fun ProbeRecord.text(): String = StringValue.parseFrom(value()).value

private fun KafkaProbe.newTopic(name: String): String = "jdbc-$name-${UUID.randomUUID()}".also { createTopic(it) }
