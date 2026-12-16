package org.voidchat.edge.ratelimit

import org.springframework.http.HttpHeaders
import org.voidchat.edge.EdgeErrorCodes
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.time.Duration
import kotlin.time.Duration.Companion.microseconds
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds
import kotlin.time.Instant

/** The rules of a rate-limit verdict and its answer: [verdictOf], [rateLimited], [rateLimitHeaders], [decisionOf]. */
class VerdictTest {
    private val rate = Rate(5, 5.seconds)

    private fun key(bucket: String) = BucketKey(bucket, "rl:$bucket:1", rate)

    private fun allowed(remaining: Int) = Decision(true, rate.limit, remaining, 1.seconds, Duration.ZERO)

    private fun refused(retryAfter: Duration = 1.seconds) = Decision(false, rate.limit, 0, 5.seconds, retryAfter)

    @Test
    fun `a request that took from no bucket describes none`() {
        assertEquals(Verdict.Allowed(null, null), verdictOf(emptyList()))
    }

    @Test
    fun `an allowed request describes its route's bucket with the fewest left, over the global one`() {
        val taken = listOf(key(GLOBAL_BUCKET) to allowed(0), key("a") to allowed(3), key("b") to allowed(1))

        assertEquals(Verdict.Allowed("b", allowed(1)), verdictOf(taken))
    }

    @Test
    fun `without a route bucket, an allowed request describes the global or the public one`() {
        assertEquals(Verdict.Allowed(PUBLIC_BUCKET, allowed(4)), verdictOf(listOf(key(PUBLIC_BUCKET) to allowed(4))))
        assertEquals(Verdict.Allowed(GLOBAL_BUCKET, allowed(2)), verdictOf(listOf(key(GLOBAL_BUCKET) to allowed(2))))
    }

    @Test
    fun `the first bucket that refuses is the verdict`() {
        val taken = listOf(key(GLOBAL_BUCKET) to allowed(9), key("a") to refused())

        assertEquals(Verdict.Refused("a", refused()), verdictOf(taken))
    }

    @Test
    fun `retry_after is rounded up to the millisecond and Retry-After up to the second`() {
        listOf(
            333_300.microseconds to (0.334 to "1"),
            1.seconds to (1.0 to "1"),
            1_000_001.microseconds to (1.001 to "2"),
            1.milliseconds to (0.001 to "1"),
        ).forEach { (retryAfter, expected) ->
            val problem = rateLimited("a", refused(retryAfter))

            assertEquals(expected.first, problem.retryAfter, "$retryAfter")
            assertEquals(listOf(expected.second), problem.headers[HttpHeaders.RETRY_AFTER], "$retryAfter")
        }
    }

    @Test
    fun `a refusal is 429 rate_limited, global only for the global bucket, with the bucket's headers`() {
        val global = rateLimited(GLOBAL_BUCKET, refused())
        val named = rateLimited("messages.send", refused())

        assertEquals(429 to EdgeErrorCodes.RATE_LIMITED, global.status to global.code)
        assertEquals(true, global.global)
        assertEquals(false, named.global)
        assertEquals(listOf("messages.send"), named.headers[BUCKET_HEADER])
        assertEquals(listOf("0"), named.headers[REMAINING_HEADER])
    }

    @Test
    fun `the limit headers carry the reset in seconds with three decimals`() {
        val decision = Decision(true, 50, 49, 2.5.seconds, Duration.ZERO)

        assertEquals(
            mapOf(
                LIMIT_HEADER to listOf("50"),
                REMAINING_HEADER to listOf("49"),
                RESET_AFTER_HEADER to listOf("2.500"),
                BUCKET_HEADER to listOf(GLOBAL_BUCKET),
            ),
            rateLimitHeaders(GLOBAL_BUCKET, decision),
        )
    }

    @Test
    fun `the script's reply is a decision and Redis's time`() {
        val (decision, now) = decisionOf(listOf(1, 4, 1_000_000, 0, 1_765_886_400_000_123), rate)

        assertEquals(Decision(true, 5, 4, 1.seconds, Duration.ZERO), decision)
        assertEquals(Instant.fromEpochSeconds(1_765_886_400, 123_000), now)
        assertFailsWith<IllegalStateException> { decisionOf(listOf(1, 2), rate) }
    }
}
