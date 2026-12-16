package org.voidchat.canary

import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.kafka.core.KafkaAdmin
import org.springframework.r2dbc.core.DatabaseClient
import org.springframework.r2dbc.core.awaitRowsUpdated
import org.springframework.r2dbc.core.awaitSingle
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.springframework.transaction.reactive.TransactionalOperator
import org.springframework.transaction.reactive.executeAndAwait
import org.voidchat.common.events.Topics
import org.voidchat.common.ids.SnowflakeGenerator
import org.voidchat.common.testing.TestInfra
import org.voidchat.common.testing.TestIssuer
import org.voidchat.protocol.Snowflake
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue
import kotlin.time.toJavaInstant

/** The pings table and the outbox together, below the REST API, against real Postgres and Kafka. */
@SpringBootTest
class PingStorageTest
    @Autowired
    constructor(
        private val db: DatabaseClient,
        private val transactions: TransactionalOperator,
        private val ids: SnowflakeGenerator,
        private val kafkaAdmin: KafkaAdmin,
    ) {
        @Test
        fun `canary_events exists once the service is up, with 12 partitions`() {
            val topic = kafkaAdmin.describeTopics(Topics.CANARY_EVENTS).getValue(Topics.CANARY_EVENTS)

            assertEquals(CANARY_EVENTS_PARTITIONS, topic.partitions().size)
        }

        @Test
        fun `a rolled-back transaction stores and publishes nothing`() =
            runBlocking<Unit> {
                val user = newUserId()
                val rolledBack = Ping(ids.next(), user, PingText("rolled back"))

                assertFailsWith<Rollback> {
                    transactions.executeAndAwait {
                        db.recordPing(rolledBack)
                        throw Rollback()
                    }
                }
                // Once this later ping is out, the relay has had its chance to publish the first one.
                val committed = Ping(ids.next(), user, PingText("committed"))
                transactions.executeAndAwait { db.recordPing(committed) }
                db.awaitOutboxDrained()

                assertEquals(listOf(committed.id), db.pingIdsOf(user))
                assertEquals(listOf(committed.id.value), publishedFor(user).map { it.pinged().id })
            }

        @Test
        fun `created_at is a virtual column`() =
            runBlocking<Unit> {
                val kind =
                    db
                        .sql(
                            "SELECT attgenerated::text AS kind FROM pg_attribute WHERE attrelid = 'pings'::regclass AND attname = 'created_at'",
                        ).map { row -> checkNotNull(row.get("kind", String::class.java)) }
                        .awaitSingle()

                assertEquals("v", kind)
            }

        @Test
        fun `created_at is the time in the id to the millisecond, read through the driver`() =
            runBlocking<Unit> {
                val user = newUserId()
                val now = System.currentTimeMillis() - Snowflake.EPOCH_MS
                val pings =
                    listOf(
                        0L,
                        1L,
                        999L,
                        1_000L,
                        1_001L,
                        now,
                        now + 1,
                        now + 999,
                        Snowflake.MAX_SINCE_EPOCH_MS - 1,
                        Snowflake.MAX_SINCE_EPOCH_MS,
                    ).flatMap { ms ->
                        listOf(
                            Snowflake.compose(ms, worker = 0, sequence = 0),
                            Snowflake.compose(ms, worker = Snowflake.MAX_WORKER, sequence = Snowflake.MAX_SEQUENCE),
                        )
                    }.map { id -> Ping(id, user, PingText("at ${Snowflake.timestampOf(id)}")) }

                pings.forEach { db.insertPing(it) }

                assertEquals(
                    pings.map { Snowflake.timestampOf(it.id).toJavaInstant() },
                    pings.map { db.createdAtOf(it.id) },
                )
            }

        @Test
        fun `created_at is the time in the id to the millisecond, across the whole id range`() =
            runBlocking<Unit> {
                val user = newUserId()
                // Every millisecond of the first and last 100 s of the id range, and 100,000 spread over all of it. The
                // bits below the timestamp, which the column must ignore, are never all zeros or all ones, so these ids
                // are not the driver test's. Compared in Postgres, whose extract(epoch ...) is exact numeric.
                val inserted =
                    db
                        .sql(SAMPLE_INSERT)
                        .bind("userId", user.value)
                        .bind("max", Snowflake.MAX_SINCE_EPOCH_MS)
                        .bind("step", Snowflake.MAX_SINCE_EPOCH_MS / SPREAD)
                        .fetch()
                        .awaitRowsUpdated()
                val wrong =
                    db
                        .sql(MISMATCHES)
                        .bind("userId", user.value)
                        .bind("epochMs", Snowflake.EPOCH_MS)
                        .map { row -> checkNotNull(row.get("n", Long::class.javaObjectType)) }
                        .awaitSingle()

                assertTrue(inserted > 2 * DENSE, "Only $inserted rows were inserted")
                assertEquals(0L, wrong, "$wrong of $inserted rows have a created_at that is not their id's millisecond")
            }

        private class Rollback : RuntimeException("rolled back on purpose")

        companion object {
            private const val DENSE = 100_000L
            private const val SPREAD = 100_000L

            private const val SAMPLE_INSERT = """
INSERT INTO pings (id, user_id, text)
SELECT DISTINCT (ms << 22) | (1 + ms % 4194302), :userId, 'sample'
FROM (
    SELECT generate_series(0::bigint, $DENSE - 1)
    UNION ALL SELECT generate_series(:max - $DENSE + 1, :max)
    UNION ALL SELECT generate_series(0::bigint, :max, :step)
) AS sample (ms)
"""

            private const val MISMATCHES = """
SELECT count(*) AS n FROM pings
WHERE user_id = :userId AND extract(epoch FROM created_at) * 1000 <> (id >> 22) + :epochMs
"""

            @JvmStatic
            @DynamicPropertySource
            fun infra(registry: DynamicPropertyRegistry) {
                TestInfra.register(registry, database = "canary_ping_storage")
                TestIssuer.shared.register(registry)
            }
        }
    }
