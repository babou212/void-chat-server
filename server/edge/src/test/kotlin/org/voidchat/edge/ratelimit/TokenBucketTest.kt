package org.voidchat.edge.ratelimit

import arrow.core.left
import arrow.core.right
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue
import kotlin.time.Duration
import kotlin.time.Duration.Companion.hours
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.minutes
import kotlin.time.Duration.Companion.seconds
import kotlin.time.Instant

class TokenBucketTest {
    private val rate = Rate(limit = 5, window = 5.seconds)
    private val start = Instant.parse("2026-12-16T12:00:00Z")

    /** [times] takes at [now], from [state]: the state after them and each decision. */
    private fun takes(
        times: Int,
        state: BucketState?,
        now: Instant,
    ): Pair<BucketState?, List<Decision>> =
        (1..times).fold(state to emptyList()) { (current, decisions), _ ->
            take(current, rate, now).let { (next, decision) -> next to decisions + decision }
        }

    @Test
    fun `five takes at one instant are allowed and the sixth is refused for one token's time`() {
        val (_, decisions) = takes(6, null, start)

        assertEquals(listOf(true, true, true, true, true, false), decisions.map { it.allowed })
        assertEquals(listOf(4, 3, 2, 1, 0, 0), decisions.map { it.remaining })
        assertTrue(decisions.all { it.limit == 5 })
        assertEquals(listOf(Duration.ZERO, Duration.ZERO, Duration.ZERO, Duration.ZERO), decisions.take(4).map { it.retryAfter })
        assertEquals(1.seconds, decisions[4].retryAfter)
        assertEquals(1.seconds, decisions[5].retryAfter)
    }

    @Test
    fun `tokens come back continuously, two and a half after 2,5 s`() {
        val (empty, _) = takes(5, null, start)
        val later = start + 2500.milliseconds

        assertEquals(2, peek(empty, rate, later).remaining)
        val (_, decisions) = takes(3, empty, later)
        assertEquals(listOf(true, true, false), decisions.map { it.allowed })
        assertEquals(500.milliseconds, decisions.last().retryAfter)
    }

    @Test
    fun `resetAfter is the time until the bucket is full`() {
        val (_, first) = take(null, rate, start)
        val (empty, decisions) = takes(5, null, start)

        assertEquals(1.seconds, first.resetAfter)
        assertEquals(5.seconds, decisions.last().resetAfter)
        assertEquals(2500.milliseconds, peek(empty, rate, start + 2500.milliseconds).resetAfter)
        assertEquals(Duration.ZERO, peek(empty, rate, start + 1.minutes).resetAfter)
    }

    @Test
    fun `a bucket holds no more than its limit, and a clock running backwards adds nothing`() {
        val (state, _) = take(null, rate, start)

        assertEquals(4, take(state, rate, start + 1.hours).second.remaining)
        assertEquals(3, take(state, rate, start - 10.seconds).second.remaining)
    }

    @Test
    fun `peek takes nothing`() {
        val (state, _) = takes(4, null, start)

        assertEquals(
            Decision(allowed = true, limit = 5, remaining = 1, resetAfter = 4.seconds, retryAfter = Duration.ZERO),
            peek(state, rate, start),
        )
        assertEquals(1, peek(state, rate, start).remaining)
        assertEquals(false, peek(takes(1, state, start).first, rate, start).allowed)
    }

    @Test
    fun `parseRate reads a limit per window`() {
        assertEquals(Rate(50, 1.seconds).right(), parseRate("50/1s"))
        assertEquals(Rate(5, 5.seconds).right(), parseRate("5/5s"))
        assertEquals(Rate(3, 1.hours).right(), parseRate("3/1h"))
        assertEquals(Rate(120, 1.minutes).right(), parseRate("120/1m"))
        assertEquals(Rate(10, 500.milliseconds).right(), parseRate(" 10/500ms "))
    }

    @Test
    fun `parseRate refuses anything else as InvalidRate, which says what it expects`() {
        val texts =
            listOf(
                "",
                "50",
                "50/",
                "/1s",
                "0/1s",
                "-1/1s",
                "50/0s",
                "50/-1s",
                "fifty/1s",
                "50/1 fortnight",
                "50/1s/2",
                "99999999999/1s",
            )

        assertEquals(texts.map { InvalidRate(it).left() }, texts.map(::parseRate))
        assertTrue("limit/window" in InvalidRate("x").describe())
    }
}
