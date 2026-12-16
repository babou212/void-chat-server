package org.voidchat.gateway

import io.lettuce.core.api.StatefulRedisConnection
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.test.web.server.LocalServerPort
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.voidchat.common.redis.Redis
import org.voidchat.common.redis.RedisRole
import org.voidchat.common.redis.RegistryKeys
import org.voidchat.common.testing.eventually
import org.voidchat.gateway.connection.CloseReason
import org.voidchat.gateway.node.GatewayNode
import org.voidchat.protocol.Snowflake
import org.voidchat.protocol.gateway.Op
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.seconds

/** AC6: a node whose slot lease is lost sends its clients away and claims a slot again under a new epoch. Its own node. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class SlotLeaseTest
    @Autowired
    constructor(
        @param:LocalServerPort private val port: Int,
        private val node: GatewayNode,
        @param:Redis(RedisRole.STATE) private val redis: StatefulRedisConnection<String, String>,
    ) {
        @Test
        fun `deleting the slot key sends RECONNECT to clients, and the node returns with a higher epoch`() =
            runBlocking<Unit> {
                val userId = newUserId()
                val route = RegistryKeys.userRoute(Snowflake(userId))
                val before = assertNotNull(node.current())
                connectClient(port).use { client ->
                    client.identify(tokenFor(userId))
                    assertTrue(before.member() in redis.sync().smembers(route))

                    redis.sync().del(RegistryKeys.gatewaySlot(before.slot))

                    assertEquals(Op.RECONNECT.code, client.nextFrame(LEASE_TIMEOUT).op)
                    assertEquals(CloseReason.Restarting.code, client.awaitClose())
                }

                assertTrue(eventually(LEASE_TIMEOUT) { (node.current()?.epoch ?: 0) > before.epoch }, "The node claims again")
                val after = assertNotNull(node.current())
                assertEquals(after.epoch.toString(), redis.sync().get(RegistryKeys.gatewaySlot(after.slot)))
                assertTrue(before.member() in redis.sync().smembers(route), "The old epoch's entry is left for fanout to drop as stale")
                assertTrue(node.state().sessions.isEmpty(), "Sessions of the old epoch are dropped")

                connectClient(port).use { client ->
                    client.identify(tokenFor(userId))
                    assertTrue(after.member() in redis.sync().smembers(route), "The node serves again under its new epoch")
                }
            }

        companion object {
            private val LEASE_TIMEOUT = 30.seconds

            // Its own context: the test takes this node's slot away.
            @DynamicPropertySource
            @JvmStatic
            fun infra(registry: DynamicPropertyRegistry) = registerGateway(registry)
        }
    }
