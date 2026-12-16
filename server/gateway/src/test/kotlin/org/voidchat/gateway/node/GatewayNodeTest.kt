package org.voidchat.gateway.node

import arrow.core.getOrElse
import io.lettuce.core.RedisClient
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import io.micrometer.observation.ObservationRegistry
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Test
import org.voidchat.common.redis.NodeRef
import org.voidchat.common.testing.TestInfra
import org.voidchat.common.testing.redisUrl
import org.voidchat.gateway.GatewayTelemetry
import org.voidchat.gateway.connection.OutboundQueue
import org.voidchat.gateway.session.ConnectionId
import org.voidchat.protocol.Snowflake
import java.time.Clock
import java.time.Duration
import java.util.Random
import java.util.concurrent.ThreadLocalRandom
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNull
import kotlin.test.assertTrue
import kotlin.test.fail
import kotlin.time.Duration.Companion.seconds

/** The node's lifecycle, without Spring: what a stop leaves behind. Route entries go to the shared Redis. */
class GatewayNodeTest {
    private val settings = NodeSettings("ws://node/gateway", replayBufferSize = 8, resumeWindow = Duration.ofSeconds(90))

    /** Runs [block] with a node on its own Redis connection, closed afterwards. */
    private fun withNode(block: suspend (GatewayNode) -> Unit) {
        val client = RedisClient.create(TestInfra.endpoints.redisUrl())
        AutoCloseable { client.shutdown() }.use {
            client.connect().use { connection ->
                val node =
                    GatewayNode(
                        settings = settings,
                        registry = GatewayRegistry(connection, 5.seconds),
                        telemetry = GatewayTelemetry(SimpleMeterRegistry(), ObservationRegistry.NOOP),
                        clock = Clock.systemUTC(),
                        random = Random(),
                        sweepEvery = 5.seconds,
                    )
                runBlocking { block(node) }
            }
        }
    }

    @Test
    fun `a node started again begins from nothing, and a stopped node answers nothing`() =
        withNode { node ->
            val user = Snowflake(ThreadLocalRandom.current().nextLong(1, Long.MAX_VALUE))
            val connection = ConnectionId(1)
            node.start()
            node.slotClaimed(NodeRef(slot = 3, epoch = 11))
            node.connected(connection, OutboundQueue(16))
            val sessionId = node.identify(connection, user).getOrElse { fail("IDENTIFY refused: $it") }
            assertEquals(setOf(sessionId), node.state().sessions.keys)
            node.stop()

            assertFailsWith<IllegalStateException> { node.identify(connection, user) }
            assertFailsWith<IllegalStateException> { node.slotLost() }

            node.start()
            try {
                assertNull(node.current(), "No slot from before the stop")
                assertTrue(node.state().sessions.isEmpty(), "No session whose socket's queue is gone")
                assertTrue(node.state().connections.isEmpty())
                assertEquals(IdentifyRefused.NoSlot, node.identify(connection, user).leftOrNull())
            } finally {
                node.stop()
            }
        }
}
