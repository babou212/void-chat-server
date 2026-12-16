package org.voidchat.gateway

import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.test.web.server.LocalServerPort
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.voidchat.gateway.node.GatewayNode
import org.voidchat.protocol.gateway.CloseCode
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.time.Duration.Companion.minutes
import kotlin.time.Duration.Companion.seconds

/**
 * AC7, code 4008: at most 16 frames may wait for a client here. The client stops reading and the test floods its
 * session with [overflow] until the network's buffers and then the queue are full.
 *
 * A write may stay unfinished for 5 minutes and heartbeats are due every 10 minutes, far longer than the flood and the
 * close take, so even on a slow machine the queue overflows before the write timeout can cut the socket (1006), and
 * the client, which never heartbeats, is not timed out (4009) first.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class SlowClientOverflowTest
    @Autowired
    constructor(
        @param:LocalServerPort private val port: Int,
        private val node: GatewayNode,
    ) {
        @Test
        fun `a client that falls behind by more than the queue limit is closed with 4008, and its session stays resumable`() =
            runBlocking<Unit> {
                val userId = newUserId()
                connectClient(port).use { client ->
                    val sessionId = node.overflow(client, userId)

                    assertEquals(CloseCode.RATE_LIMITED.code, client.awaitClose(60.seconds))
                    assertNotNull(node.state().sessions[sessionId], "The session is kept for RESUME")
                }
            }

        companion object {
            @DynamicPropertySource
            @JvmStatic
            fun infra(registry: DynamicPropertyRegistry) =
                registerGateway(
                    registry,
                    slowClientSettings(
                        writeTimeout = 5.minutes,
                        more = mapOf("voidchat.gateway.heartbeat-interval" to "10m"),
                    ),
                )
        }
    }
