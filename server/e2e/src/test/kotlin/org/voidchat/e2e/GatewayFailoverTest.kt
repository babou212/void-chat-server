package org.voidchat.e2e

import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.JsonPrimitive
import org.junit.jupiter.api.Test
import org.voidchat.common.testing.eventually
import org.voidchat.gateway.testing.TestGatewayClient
import org.voidchat.protocol.gateway.Op
import kotlin.test.assertEquals
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds
import kotlin.time.TimeSource

/**
 * AC3: gateway node A crashes, and its client starts again on node B. A class of its own, with its own spine, because
 * it kills node A.
 */
class GatewayFailoverTest : SpineTest() {
    @Test
    fun `after node A is killed, RESUME on B is refused, IDENTIFY works, pings arrive through B, and A's route member goes`() =
        runBlocking<Unit> {
            val userId = newUserId()
            val token = tokenFor(userId)
            withRedis { redis ->
                connectClient(spine.gatewayA.gatewayUrl).use { onA ->
                    val ready = onA.identify(token)
                    // The user's only session is on A, so the route set holds A's member alone.
                    val memberA = redis.routeOf(userId).single()

                    spine.gatewayA.kill()
                    val killed = TimeSource.Monotonic.markNow()
                    assertEquals(TestGatewayClient.ABNORMAL_CLOSURE, onA.awaitClose(), "A's sockets die with it, without a close frame")

                    connectClient(spine.gatewayB.gatewayUrl).use { onB ->
                        assertEquals(Op.HELLO.code, onB.nextFrame().op)
                        onB.resume(token, ready.sessionId, seq = 1)
                        val refused = onB.nextFrame()
                        assertEquals(
                            Op.INVALID_SESSION.code to JsonPrimitive(false),
                            refused.op to refused.d,
                            "B does not know A's session",
                        )

                        onB.identify(token)
                        val memberB = (redis.routeOf(userId) - memberA).single()
                        val posted = http.postPing(spine.canary.url, token, "after the crash")
                        assertEquals(posted.id, onB.nextPing().id, "A new ping arrives through B")

                        // fanout removes a stale member only when an event meets it, once A's 3 s lease has expired. So
                        // each check posts a fresh ping for fanout to route, and sees what the pings before it did.
                        val removed =
                            eventually(STALE_MEMBER_DEADLINE - killed.elapsedNow(), interval = 500.milliseconds) {
                                http.postPing(spine.canary.url, token, "after the crash")
                                memberA !in redis.routeOf(userId)
                            }
                        assertTrue(removed, "A's member $memberA is still in the route set $STALE_MEMBER_DEADLINE after the kill")
                        println("A's route member $memberA was gone ${killed.elapsedNow()} after the kill")
                        assertEquals(setOf(memberB), redis.routeOf(userId), "B's member stays")
                    }
                }
            }
        }

    private companion object {
        val STALE_MEMBER_DEADLINE = 10.seconds
    }
}
