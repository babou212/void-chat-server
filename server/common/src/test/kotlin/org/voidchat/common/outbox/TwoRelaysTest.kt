package org.voidchat.common.outbox

import io.r2dbc.spi.ConnectionFactory
import kotlinx.coroutines.runBlocking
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
import org.voidchat.common.testing.KafkaProbe
import org.voidchat.common.testing.TestInfra
import org.voidchat.common.testing.eventually
import java.time.Clock
import kotlin.test.assertEquals
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.seconds

/** Two relays on one database, as when a service runs two instances: the service's own, and one the test starts. */
@SpringBootTest(classes = [OutboxTestApplication::class], properties = [OUTBOX_TEST_MIGRATIONS])
class TwoRelaysTest
    @Autowired
    constructor(
        private val relay: OutboxRelay,
        private val connectionFactory: ConnectionFactory,
        private val kafkaProperties: KafkaProperties,
        private val settings: OutboxProperties,
        private val db: DatabaseClient,
        transactionManager: ReactiveTransactionManager,
    ) {
        private val transactions = TransactionalOperator.create(transactionManager)

        @Test
        fun `with two relays on one database, 50 appends produce exactly 50 records`() =
            runBlocking<Unit> {
                secondRelay().running { second ->
                    assertTrue(eventually(10.seconds) { relay.isLeader != second.isLeader }, "Expected exactly one leader")
                    KafkaProbe().use { probe ->
                        val topic = probe.newTopic("two-relays", partitions = 3)

                        (1L..50L).forEach { id ->
                            transactions.executeAndAwait { db.appendOutbox(topic, "user-$id".encodeToByteArray(), pinged(id)) }
                        }

                        assertTrue(eventually(10.seconds) { db.outboxRows(topic) == 0L })
                        val records = probe.collect(topic, timeout = 3.seconds)
                        assertEquals(50, records.size)
                        assertEquals((1L..50L).toSet(), records.map { it.pingedId() }.toSet())
                    }
                }
            }

        @Test
        fun `a leader that loses its connection loses the lead, and the relays elect one again`() =
            runBlocking<Unit> {
                secondRelay().running { second ->
                    assertTrue(eventually(10.seconds) { relay.isLeader != second.isLeader }, "Expected exactly one leader")
                    val leader = if (relay.isLeader) relay else second

                    assertEquals(1L, db.terminateLockHolders())

                    assertTrue(eventually(10.seconds) { !leader.isLeader }, "The old leader still thinks it leads")
                    assertTrue(eventually(10.seconds) { relay.isLeader != second.isLeader }, "No single new leader")
                    KafkaProbe().use { probe ->
                        val topic = probe.newTopic("failover")
                        (1L..10L).forEach { id -> transactions.executeAndAwait { db.appendOutbox(topic, null, pinged(id)) } }

                        assertTrue(eventually(10.seconds) { db.outboxRows(topic) == 0L })
                        assertEquals((1L..10L).toList(), probe.collect(topic, timeout = 3.seconds).map { it.pingedId() })
                    }
                }
            }

        private fun secondRelay(): OutboxRelay =
            outboxRelay(
                connectionFactory = connectionFactory,
                kafkaConfig = KafkaConfigBuilder.of(kafkaProperties).producer().build(),
                settings = settings,
                telemetry = OutboxTelemetry.noop(),
                clock = Clock.systemUTC(),
            )

        /** Ends the sessions holding an advisory lock in this database, which here is only the leader's. */
        private suspend fun DatabaseClient.terminateLockHolders(): Long =
            sql(
                """
                SELECT count(pg_terminate_backend(pid)) AS n FROM pg_locks
                WHERE locktype = 'advisory' AND granted
                AND database = (SELECT oid FROM pg_database WHERE datname = current_database())
                """,
            ).map { row -> checkNotNull(row.get("n", Long::class.javaObjectType)) }
                .awaitSingle()

        companion object {
            @JvmStatic
            @DynamicPropertySource
            fun infra(registry: DynamicPropertyRegistry) = TestInfra.register(registry, database = "outbox_two_relays")
        }
    }
