package org.voidchat.gateway

import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.JsonPrimitive
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.test.web.server.LocalServerPort
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.voidchat.gateway.node.GatewayNode
import org.voidchat.gateway.testing.TestGatewayClient
import org.voidchat.protocol.Snowflake
import org.voidchat.protocol.gateway.Op
import kotlin.test.assertEquals

/**
 * AC4: RESUME that cannot be honoured gets INVALID_SESSION, and the same socket can identify after it. The node keeps
 * only 4 frames per session, so a short absence rolls the buffer over.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class InvalidSessionTest
    @Autowired
    constructor(
        @param:LocalServerPort private val port: Int,
        private val node: GatewayNode,
    ) {
        @Test
        fun `RESUME of an unknown session gives INVALID_SESSION, then IDENTIFY works`() =
            runBlocking<Unit> {
                val userId = newUserId()
                connectClient(port).use { client ->
                    client.resume(tokenFor(userId), sessionId = "0".repeat(32), seq = 1)
                    client.expectInvalidSession()
                    assertEquals(Snowflake(userId), client.identify(tokenFor(userId)).userId)
                }
            }

        @Test
        fun `RESUME with the token of another user gives INVALID_SESSION, then IDENTIFY works`() =
            runBlocking<Unit> {
                val owner = newUserId()
                val intruder = newUserId()
                connectClient(port).use { ownerClient ->
                    val ready = ownerClient.identify(tokenFor(owner))
                    connectClient(port).use { client ->
                        client.resume(tokenFor(intruder), ready.sessionId, seq = 1)
                        client.expectInvalidSession()
                        assertEquals(Snowflake(intruder), client.identify(tokenFor(intruder)).userId)
                    }
                    assertEquals(
                        setOf(ready.sessionId),
                        node
                            .state()
                            .sessionsOf(Snowflake(owner))
                            .map { it.value }
                            .toSet(),
                    )
                }
            }

        @Test
        fun `RESUME from a sequence older than the buffer gives INVALID_SESSION, then IDENTIFY works`() =
            runBlocking<Unit> {
                val userId = newUserId()
                val ready = connectClient(port).use { client -> client.identify(tokenFor(userId)).also { client.drop() } }
                node.sendToInbox((1..5).map { n -> userRecord(listOf(userId), """{"n":$n}""") })
                // Frames 2 to 6: the buffer holds 3 to 6, so frame 2 is gone.
                node.awaitLastSeq(ready.sessionId, 6)

                connectClient(port).use { client ->
                    client.resume(tokenFor(userId), ready.sessionId, seq = 1)
                    client.expectInvalidSession()
                    assertEquals(Snowflake(userId), client.identify(tokenFor(userId)).userId)
                }
            }

        private suspend fun TestGatewayClient.expectInvalidSession() {
            assertEquals(Op.HELLO.code, nextFrame().op)
            val answer = nextFrame()
            assertEquals(Op.INVALID_SESSION.code, answer.op, "$answer")
            assertEquals(JsonPrimitive(false), answer.d)
        }

        companion object {
            @DynamicPropertySource
            @JvmStatic
            fun infra(registry: DynamicPropertyRegistry) = registerGateway(registry, mapOf("voidchat.gateway.replay-buffer-size" to "4"))
        }
    }
