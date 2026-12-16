package org.voidchat.gateway

import io.lettuce.core.api.StatefulRedisConnection
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.test.web.server.LocalServerPort
import org.springframework.test.annotation.DirtiesContext
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.testcontainers.containers.GenericContainer
import org.testcontainers.containers.wait.strategy.Wait
import org.testcontainers.utility.DockerImageName
import org.voidchat.common.redis.Redis
import org.voidchat.common.redis.RedisRole
import org.voidchat.common.redis.RegistryKeys
import org.voidchat.common.testing.Images
import org.voidchat.common.testing.eventually
import org.voidchat.common.testing.whilePaused
import org.voidchat.gateway.connection.CloseReason
import org.voidchat.gateway.node.GatewayNode
import org.voidchat.protocol.Snowflake
import org.voidchat.protocol.gateway.Op
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.seconds

/**
 * A node that loses its lease by time rather than by a renewal finding it gone: its Redis stops answering, with a
 * session open, for longer than the lease's time to live (3 s, renewed every second). Its own context and its own
 * Redis, so the pause takes no other test's slot; the context is closed after the class.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@DirtiesContext
class LeaseExpiryTest
    @Autowired
    constructor(
        @param:LocalServerPort private val port: Int,
        private val node: GatewayNode,
        @param:Redis(RedisRole.STATE) private val redis: StatefulRedisConnection<String, String>,
    ) {
        @Test
        fun `a node cut off from Redis sends RECONNECT when its lease runs out, then returns at a new epoch without old sessions`() =
            runBlocking<Unit> {
                val userId = newUserId()
                val before = assertNotNull(node.current())
                connectClient(port).use { client ->
                    client.identify(tokenFor(userId))
                    whilePaused(ownRedis) {
                        assertEquals(Op.RECONNECT.code, client.nextFrame(LOSS_TIMEOUT).op, "RECONNECT once the lease has run out")
                        assertEquals(CloseReason.Restarting.code, client.awaitClose())
                        assertTrue(eventually(LOSS_TIMEOUT) { node.current() == null }, "The node holds no slot while Redis is away")
                        assertTrue(node.state().sessions.isEmpty(), "Its sessions are dropped")
                    }
                }

                assertTrue(
                    eventually(RETURN_TIMEOUT) { (node.current()?.epoch ?: 0) > before.epoch },
                    "The node claims again under a new epoch",
                )
                assertTrue(node.state().sessions.isEmpty(), "No session of the old epoch came back")
                val after = assertNotNull(node.current())
                connectClient(port).use { client ->
                    client.identify(tokenFor(userId))
                    assertTrue(
                        after.member() in redis.sync().smembers(RegistryKeys.userRoute(Snowflake(userId))),
                        "The node serves again under its new epoch",
                    )
                }
            }

        companion object {
            private const val REDIS_PORT = 6379

            // The lease lasts 3 s; losing it takes at most that plus one renewal attempt.
            private val LOSS_TIMEOUT = 10.seconds
            private val RETURN_TIMEOUT = 30.seconds

            /** A Redis of this class's own: pausing the shared one would take the slot of every other context's node. */
            private val ownRedis: GenericContainer<*> by lazy {
                GenericContainer(DockerImageName.parse(Images.REDIS))
                    .withExposedPorts(REDIS_PORT)
                    .waitingFor(Wait.forLogMessage(".*Ready to accept connections.*\\n", 1))
                    .apply { start() }
            }

            @DynamicPropertySource
            @JvmStatic
            fun infra(registry: DynamicPropertyRegistry) =
                registerGateway(
                    registry,
                    mapOf(
                        "voidchat.redis.state.url" to "redis://${ownRedis.host}:${ownRedis.getMappedPort(REDIS_PORT)}",
                        "voidchat.gateway.lease-ttl" to "3s",
                        "voidchat.gateway.lease-renew" to "1s",
                    ),
                )
        }
    }
