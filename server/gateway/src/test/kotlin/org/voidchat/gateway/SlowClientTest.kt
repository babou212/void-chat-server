package org.voidchat.gateway

import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.test.web.server.LocalServerPort
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.voidchat.common.testing.eventually
import org.voidchat.gateway.node.GatewayNode
import org.voidchat.gateway.session.Link
import org.voidchat.gateway.session.SessionId
import org.voidchat.gateway.testing.TestGatewayClient
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertTrue
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds

/**
 * AC7, a client that never reads again: at most 16 frames may wait for a client here, and a write may stay unfinished
 * for 6 s. The client stops reading and the test floods its session with [overflow]. The 4008 close itself is
 * [SlowClientOverflowTest]'s.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class SlowClientTest
    @Autowired
    constructor(
        @param:LocalServerPort private val port: Int,
        private val node: GatewayNode,
    ) {
        @Test
        fun `a client that never reads again is cut off after the write timeout, without a close frame`() =
            runBlocking<Unit> {
                val userId = newUserId()
                connectClient(port).use { client ->
                    val sessionId = node.overflow(client, userId)

                    delay(WRITE_TIMEOUT + 3.seconds)

                    assertEquals(TestGatewayClient.ABNORMAL_CLOSURE, client.awaitClose(), "The 4008 close frame never got through")
                    assertNotNull(node.state().sessions[sessionId], "The session is kept for RESUME")
                }
            }

        companion object {
            private val WRITE_TIMEOUT = 6.seconds

            @DynamicPropertySource
            @JvmStatic
            fun infra(registry: DynamicPropertyRegistry) = registerGateway(registry, slowClientSettings(WRITE_TIMEOUT))
        }
    }

/**
 * The gateway settings of the slow-client tests: at most 16 frames may wait for a client, 8 are kept for RESUME, and
 * a write may stay unfinished for [writeTimeout]; plus [more].
 */
fun slowClientSettings(
    writeTimeout: Duration,
    more: Map<String, String> = emptyMap(),
): Map<String, String> =
    mapOf(
        "voidchat.gateway.outbound-queue-limit" to "16",
        "voidchat.gateway.replay-buffer-size" to "8",
        "voidchat.gateway.write-timeout" to "${writeTimeout.inWholeSeconds}s",
    ) + more

/**
 * Identifies [client] as [userId], stops it reading, and writes 32 KB records for it, round by round, until the
 * network's buffers and then the session's queue are full and the node detaches the session; the session's id.
 */
suspend fun GatewayNode.overflow(
    client: TestGatewayClient,
    userId: Long,
): SessionId {
    val sessionId = SessionId(client.identify(tokenFor(userId)).sessionId)
    client.pauseReading()
    val payload = "\"" + "x".repeat(PAYLOAD_CHARS) + "\""
    val detached =
        flood(ROUNDS) {
            sendToInbox(List(RECORDS_PER_ROUND) { userRecord(listOf(userId), payload) })
            eventually(ROUND_WAIT) { state().sessions[sessionId]?.link is Link.Detached }
        }
    assertTrue(detached, "The queue never overflowed")
    return sessionId
}

/** Runs [round] until it returns true, at most [rounds] times; whether it did. */
private tailrec suspend fun flood(
    rounds: Int,
    round: suspend () -> Boolean,
): Boolean =
    when {
        rounds == 0 -> false
        round() -> true
        else -> flood(rounds - 1, round)
    }

private const val PAYLOAD_CHARS = 32 * 1024
private const val RECORDS_PER_ROUND = 100
private const val ROUNDS = 40
private val ROUND_WAIT = 500.milliseconds
