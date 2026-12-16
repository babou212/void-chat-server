package org.voidchat.edge.ratelimit

import io.lettuce.core.RedisClient
import io.lettuce.core.api.StatefulRedisConnection
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.AfterEach
import org.voidchat.edge.isolatedRedisUrl
import java.util.UUID
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds

/** The Lua script edge runs in Redis and the pure [take] are one algorithm. */
class TokenBucketParityTest {
    private val client: RedisClient = RedisClient.create(isolatedRedisUrl())
    private val connection: StatefulRedisConnection<String, String> = client.connect()
    private val limiter = RedisRateLimiter(connection)

    @AfterEach
    fun close() {
        connection.close()
        client.shutdown()
    }

    private fun assertSame(
        expected: Decision,
        actual: Decision,
        step: Int,
    ) {
        assertEquals(
            expected.copy(resetAfter = Duration.ZERO, retryAfter = Duration.ZERO),
            actual.copy(resetAfter = Duration.ZERO, retryAfter = Duration.ZERO),
            "step $step",
        )
        assertTrue((expected.resetAfter - actual.resetAfter).absoluteValue <= TOLERANCE, "step $step: $expected, $actual")
        assertTrue((expected.retryAfter - actual.retryAfter).absoluteValue <= TOLERANCE, "step $step: $expected, $actual")
    }

    @Test
    fun `a scripted sequence of takes and peeks gives the same decisions from the script and from take`() =
        runBlocking {
            val rate = Rate(limit = 5, window = 1.seconds)
            val key = "rl:parity:${UUID.randomUUID()}"

            SCRIPT.withIndex().fold(null as BucketState?) { state, (step, move) ->
                delay(move.pause)
                val (actual, now) = limiter.evaluate(key, rate, move.cost)
                if (move.cost == 0) {
                    assertSame(peek(state, rate, now), actual, step)
                    state
                } else {
                    val (next, expected) = take(state, rate, now)
                    assertSame(expected, actual, step)
                    next
                }
            }
            Unit
        }

    @Test
    fun `take and peek go through the script`() =
        runBlocking {
            val rate = Rate(limit = 2, window = 1.seconds)
            val key = "rl:parity:${UUID.randomUUID()}"

            assertEquals(2, limiter.peek(key, rate).remaining)
            assertEquals(listOf(true, true, false), List(3) { limiter.take(key, rate).allowed })
            assertEquals(false, limiter.peek(key, rate).allowed)
        }

    /** One step: wait [pause], then take a token ([cost] 1) or look ([cost] 0). */
    private data class Move(
        val pause: Duration,
        val cost: Int = 1,
    )

    companion object {
        private val TOLERANCE = 5.milliseconds

        private val SCRIPT: List<Move> =
            listOf(
                Move(Duration.ZERO, cost = 0),
                Move(Duration.ZERO),
                Move(Duration.ZERO),
                Move(Duration.ZERO),
                Move(Duration.ZERO),
                Move(Duration.ZERO),
                // Empty: refused, and refused again on a look.
                Move(Duration.ZERO),
                Move(Duration.ZERO, cost = 0),
                Move(300.milliseconds),
                Move(450.milliseconds),
                Move(10.milliseconds),
                Move(10.milliseconds),
                Move(1200.milliseconds, cost = 0),
                Move(Duration.ZERO),
                Move(Duration.ZERO),
                Move(Duration.ZERO),
                Move(Duration.ZERO),
                Move(Duration.ZERO),
                Move(Duration.ZERO),
                Move(150.milliseconds),
            )
    }
}
