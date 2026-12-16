package org.voidchat.edge.ratelimit

import kotlinx.coroutines.runBlocking
import org.voidchat.common.testing.SteppingClock
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds
import kotlin.time.Instant

class InMemoryRateLimiterTest {
    private val clock = SteppingClock()
    private val rate = Rate(2, 1.seconds)

    @Test
    fun `it decides as take does, per key`() =
        runBlocking {
            val limiter = InMemoryRateLimiter(clock)

            assertEquals(listOf(true, true, false), List(3) { limiter.take("a", rate).allowed })
            assertEquals(true, limiter.take("b", rate).allowed)
            assertEquals(false, limiter.peek("a", rate).allowed)
            clock.advance(0.5.seconds)
            assertEquals(true, limiter.take("a", rate).allowed)
        }

    @Test
    fun `past its room it forgets full buckets first, and never keeps more than it may`() =
        runBlocking {
            val limiter = InMemoryRateLimiter(clock, maxBuckets = 10)

            repeat(10) { limiter.take("old-$it", rate) }
            clock.advance(1.seconds)
            limiter.take("busy", rate)
            limiter.take("busy", rate)
            // The refilled buckets go; the empty one stays.
            limiter.take("new", rate)
            assertEquals(false, limiter.peek("busy", rate).allowed)

            repeat(100) { limiter.take("flood-$it", rate) }
            assertTrue(limiter.size() <= 10, "${limiter.size()} buckets")
        }

    @Test
    fun `evictions drop the full buckets, then the least recently used down to nine tenths`() {
        val start = Instant.parse("2026-12-16T12:00:00Z")
        val used = { at: Instant -> StoredBucket(BucketState(0.0, at), rate, Decision(false, 2, 0, 1.seconds, 0.5.seconds)) }
        val buckets =
            mapOf(
                "full" to StoredBucket(BucketState(2.0, start), rate, Decision(true, 2, 2, Duration.ZERO, Duration.ZERO)),
                "oldest" to used(start + 1.milliseconds),
                "newest" to used(start + 4.milliseconds),
                "older" to used(start + 2.milliseconds),
                "newer" to used(start + 3.milliseconds),
            )

        // Room for 3 keeps 2 (nine tenths of 3, rounded down): the full one goes, then the two least recently used.
        assertEquals(setOf("full", "oldest", "older"), evictions(buckets, start + 5.milliseconds, maxBuckets = 3))
        assertEquals(setOf("full"), evictions(buckets, start + 5.milliseconds, maxBuckets = 10))
    }
}
