package org.voidchat.fanout

import io.lettuce.core.api.StatefulRedisConnection
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import kotlinx.coroutines.runBlocking
import org.voidchat.common.redis.NodeRef
import org.voidchat.common.redis.RegistryKeys
import org.voidchat.protocol.Snowflake
import kotlin.test.Test
import kotlin.test.assertEquals

/** The router against the shared Redis. Users and slots are this class's own. */
class RouterTest {
    @Test
    fun `users who share a node get it once, and stale members are removed and counted`() =
        withRedis { connection ->
            val redis = connection.sync()
            val meters = SimpleMeterRegistry()
            val shared = NodeRef(81, 1)
            val own = NodeRef(82, 6)
            redis.holdSlot(shared)
            redis.holdSlot(own)
            redis.set(RegistryKeys.gatewaySlot(83), "2")
            redis.del(RegistryKeys.gatewaySlot(84))
            redis.addRoute(8101, shared.member(), own.member(), "83:1", "84:1", "not a node")
            redis.addRoute(8102, shared.member())

            val nodes =
                runBlocking { router(connection, meters).nodesForUsers(listOf(8101L, 8102L, 8101L).map(::Snowflake)) }

            assertEquals(setOf(shared, own), nodes)
            assertEquals(setOf(shared.member(), own.member()), redis.route(8101))
            assertEquals(setOf(shared.member()), redis.route(8102))
            assertEquals(3.0, meters.counter(FanoutTelemetry.STALE_REMOVED).count())
        }

    @Test
    fun `a user with no route has no nodes, and nothing is removed`() =
        withRedis { connection ->
            val meters = SimpleMeterRegistry()

            val nodes = runBlocking { router(connection, meters).nodesForUsers(listOf(Snowflake(8103))) }

            assertEquals(emptySet(), nodes)
            assertEquals(0.0, meters.counter(FanoutTelemetry.STALE_REMOVED).count())
        }

    @Test
    fun `a node on a slot with no inbox partition is skipped and counted, and stays in the route`() =
        withRedis { connection ->
            val redis = connection.sync()
            val meters = SimpleMeterRegistry()
            val routable = NodeRef(85, 1)
            val beyond = NodeRef(PARTITIONS, 3)
            redis.holdSlot(routable)
            redis.holdSlot(beyond)
            redis.addRoute(8104, routable.member(), beyond.member())

            val nodes = runBlocking { router(connection, meters).nodesForUsers(listOf(Snowflake(8104))) }

            assertEquals(setOf(routable), nodes)
            assertEquals(setOf(routable.member(), beyond.member()), redis.route(8104))
            assertEquals(1.0, meters.counter(FanoutTelemetry.UNROUTABLE).count())
            assertEquals(0.0, meters.counter(FanoutTelemetry.STALE_REMOVED).count())
        }

    private fun router(
        connection: StatefulRedisConnection<String, String>,
        meters: MeterRegistry,
    ): Router = Router(connection, PARTITIONS, FanoutTelemetry(meters))

    private companion object {
        const val PARTITIONS = GatewayInboxProperties.DEFAULT_INBOX_PARTITIONS
    }
}
