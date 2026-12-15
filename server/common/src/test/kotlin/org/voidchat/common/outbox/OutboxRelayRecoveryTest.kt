package org.voidchat.common.outbox

import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import io.micrometer.observation.ObservationRegistry
import io.r2dbc.spi.ConnectionFactory
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import org.apache.kafka.clients.producer.Callback
import org.apache.kafka.clients.producer.MockProducer
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.clients.producer.RecordMetadata
import org.apache.kafka.common.errors.TimeoutException
import org.apache.kafka.common.serialization.ByteArraySerializer
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.kafka.autoconfigure.KafkaConfigBuilder
import org.springframework.boot.kafka.autoconfigure.KafkaProperties
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.r2dbc.core.DatabaseClient
import org.springframework.r2dbc.core.awaitSingle
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.springframework.transaction.ReactiveTransactionManager
import org.springframework.transaction.reactive.TransactionalOperator
import org.springframework.transaction.reactive.executeAndAwait
import org.voidchat.common.events.EventHeaders
import org.voidchat.common.kafka.NO_OUTBOX_RELAY
import org.voidchat.common.testing.KafkaProbe
import org.voidchat.common.testing.TestInfra
import org.voidchat.common.testing.eventually
import org.voidchat.common.testing.whilePaused
import org.voidchat.proto.canary.v1.CanaryEvent
import java.time.Clock
import java.util.UUID
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.Future
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds
import kotlin.time.TimeSource
import kotlin.time.toJavaDuration

/**
 * How a relay recovers from a database that stops answering and from Kafka refusing records. The service's own relay
 * is off, so the relay each test builds is the only one on the database.
 */
@SpringBootTest(classes = [OutboxTestApplication::class], properties = [OUTBOX_TEST_MIGRATIONS, NO_OUTBOX_RELAY])
class OutboxRelayRecoveryTest
    @Autowired
    constructor(
        private val connectionFactory: ConnectionFactory,
        private val kafkaProperties: KafkaProperties,
        private val db: DatabaseClient,
        transactionManager: ReactiveTransactionManager,
    ) {
        private val transactions = TransactionalOperator.create(transactionManager)
        private val postgres = checkNotNull(connectionFactory.postgresqlConnectionFactory())

        @Test
        fun `the lock connection has Postgres probe it with TCP keepalives, so a dead leader's session ends within about 25 s`() =
            runBlocking<Unit> {
                // The relay opens its lock connection with withLeaderConnection; this reads the settings on one.
                val settings =
                    postgres.withLeaderConnection(QUERY_TIMEOUT) { _, leader ->
                        leader
                            .sql(KEEPALIVE_SETTINGS)
                            .map { row -> KEEPALIVE_COLUMNS.associateWith { row.get(it, String::class.java) } }
                            .awaitSingle()
                    }

                assertEquals(
                    mapOf(
                        "keepalives_idle" to "10",
                        "keepalives_interval" to "5",
                        "keepalives_count" to "3",
                        "user_timeout" to "25000",
                    ),
                    settings,
                )
            }

        @Test
        fun `a leader whose database stops answering gives up the lead within the query timeout, and leads again once it is back`() =
            runBlocking<Unit> {
                val meters = SimpleMeterRegistry()
                val relay =
                    outboxRelay(
                        connectionFactory = connectionFactory,
                        kafkaConfig = KafkaConfigBuilder.of(kafkaProperties).producer().build(),
                        settings = SETTINGS,
                        telemetry = OutboxTelemetry(meters, ObservationRegistry.NOOP),
                        clock = Clock.systemUTC(),
                    )

                relay.running {
                    assertTrue(eventually(10.seconds) { relay.isLeader }, "The relay never led")

                    whilePaused(TestInfra.postgres) {
                        val pausedAt = TimeSource.Monotonic.markNow()
                        // It notices on its next poll, whose read gets no answer within the query timeout.
                        assertTrue(
                            eventually(POLL_INTERVAL + QUERY_TIMEOUT + 1.seconds) { !relay.isLeader },
                            "The relay still leads ${pausedAt.elapsedNow()} after its database stopped answering",
                        )
                        // Paused past another query timeout, so that connecting again times out as well.
                        delay(QUERY_TIMEOUT + 1.seconds)
                        assertFalse(relay.isLeader, "The relay leads again while its database is paused")
                    }

                    assertTrue(eventually(30.seconds) { relay.isLeader }, "The relay did not lead again after its database came back")
                    KafkaProbe().use { probe ->
                        val topic = probe.newTopic("after-pause")

                        transactions.executeAndAwait { db.appendOutbox(topic, null, pinged(1)) }

                        assertTrue(eventually(10.seconds) { db.outboxRows(topic) == 0L }, "The row is still there 10 s after the commit")
                        assertEquals(listOf(1L), probe.collect(topic, timeout = 3.seconds).map { it.pingedId() })
                    }
                }
                assertTrue(meters.counter("voidchat.outbox.failures", "reason", "connection").count() >= 1)
            }

        @Test
        fun `when Kafka refuses a batch its rows stay, and the relay reads and sends them again after a pause, never spinning`() =
            runBlocking<Unit> {
                val meters = SimpleMeterRegistry()
                val producer = RefusingProducer(refusals = 3)
                val relay =
                    OutboxRelay(
                        connections = postgres,
                        newProducer = { producer },
                        settings = SETTINGS,
                        telemetry = OutboxTelemetry(meters, ObservationRegistry.NOOP),
                        clock = Clock.systemUTC(),
                    )
                val topic = "refused-${UUID.randomUUID()}"

                relay.running {
                    transactions.executeAndAwait { db.appendOutbox(topic, null, pinged(1)) }

                    assertTrue(eventually(10.seconds) { producer.attempts().isNotEmpty() }, "The relay never sent the row")
                    assertEquals(1L, db.outboxRows(topic), "The row left the outbox though Kafka refused it")
                    assertTrue(eventually(10.seconds) { db.outboxRows(topic) == 0L }, "The row was never published")
                }

                // Three refused sends, each followed by a pause and a fresh read of the same row, then the one accepted.
                val attempts = producer.attempts()
                assertEquals(4, attempts.size, "Expected 3 refused sends and 1 accepted, got ${attempts.size}")
                assertEquals(1, attempts.map { it.eventId() }.distinct().size, "The attempts were not all of the same row")
                val pauses = attempts.zipWithNext { earlier, later -> later.at - earlier.at }
                assertTrue(
                    pauses.all { it >= OutboxRelay.RETRY_PAUSE - 100.milliseconds },
                    "The relay did not pause between sends: $pauses",
                )
                assertEquals(3.0, meters.counter("voidchat.outbox.failures", "reason", "publish").count())
                assertEquals(listOf(1L), producer.history().map { CanaryEvent.parseFrom(it.value()).pinged.id })
            }

        companion object {
            private val POLL_INTERVAL = 200.milliseconds
            private val QUERY_TIMEOUT = 2.seconds
            private val SETTINGS =
                OutboxProperties(pollInterval = POLL_INTERVAL.toJavaDuration(), queryTimeout = QUERY_TIMEOUT.toJavaDuration())

            private val KEEPALIVE_COLUMNS = listOf("keepalives_idle", "keepalives_interval", "keepalives_count", "user_timeout")
            private const val KEEPALIVE_SETTINGS = """
                SELECT current_setting('tcp_keepalives_idle') AS keepalives_idle,
                       current_setting('tcp_keepalives_interval') AS keepalives_interval,
                       current_setting('tcp_keepalives_count') AS keepalives_count,
                       current_setting('tcp_user_timeout') AS user_timeout
                """

            @JvmStatic
            @DynamicPropertySource
            fun infra(registry: DynamicPropertyRegistry) = TestInfra.register(registry, database = "outbox_relay_recovery")
        }
    }

/** A send the relay attempted, and when. */
private data class Attempt(
    val at: TimeSource.Monotonic.ValueTimeMark,
    val record: ProducerRecord<ByteArray?, ByteArray>,
) {
    fun eventId(): String? =
        record
            .headers()
            .lastHeader(EventHeaders.EVENT_ID)
            ?.value()
            ?.decodeToString()
}

/**
 * Kafka's MockProducer, refusing the first [refusals] records sent to it as a broker that cannot take them in time
 * does, and accepting the rest. It notes every attempt.
 */
private class RefusingProducer(
    private val refusals: Int,
) : MockProducer<ByteArray?, ByteArray>(true, null, ByteArraySerializer(), ByteArraySerializer()) {
    private val sends = ConcurrentLinkedQueue<Attempt>()

    fun attempts(): List<Attempt> = sends.toList()

    override fun send(
        record: ProducerRecord<ByteArray?, ByteArray>,
        callback: Callback?,
    ): Future<RecordMetadata> {
        sends.add(Attempt(TimeSource.Monotonic.markNow(), record))
        return if (sends.size <= refusals) refuse(callback) else super.send(record, callback)
    }

    private fun refuse(callback: Callback?): Future<RecordMetadata> {
        val refused = TimeoutException("Refused on purpose")
        callback?.onCompletion(null, refused)
        return CompletableFuture.failedFuture(refused)
    }
}
