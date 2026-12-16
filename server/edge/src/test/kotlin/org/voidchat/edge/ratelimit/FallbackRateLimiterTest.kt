package org.voidchat.edge.ratelimit

import kotlinx.coroutines.runBlocking
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds
import kotlin.time.TestTimeSource

/** The outage rules of [FallbackRateLimiter], on a test clock, with a primary that can be switched off. */
class FallbackRateLimiterTest {
    private val rate = Rate(5, 5.seconds)
    private val time = TestTimeSource()

    /** A primary that answers or fails as [down] says, and counts how often it is asked: it observes the limiter's effects. */
    private class SwitchablePrimary : RateLimiter {
        val down = AtomicBoolean(false)
        val asked = AtomicInteger()

        override suspend fun take(
            key: String,
            rate: Rate,
        ): Decision = answer(rate)

        override suspend fun peek(
            key: String,
            rate: Rate,
        ): Decision = answer(rate)

        private fun answer(rate: Rate): Decision {
            asked.incrementAndGet()
            check(!down.get()) { "Redis is down" }
            return Decision(true, rate.limit, rate.limit - 1, rate.window, Duration.ZERO)
        }
    }

    /** What the limiter reported, in order. */
    private class RecordedTelemetry : RateLimitTelemetry {
        val fallbacks = AtomicInteger()
        val degraded = ConcurrentLinkedQueue<Boolean>()

        override fun fallback() {
            fallbacks.incrementAndGet()
        }

        override fun degraded(degraded: Boolean) {
            this.degraded.add(degraded)
        }

        override fun refused(bucket: String) = Unit
    }

    private val primary = SwitchablePrimary()
    private val telemetry = RecordedTelemetry()
    private val limiter = FallbackRateLimiter(primary, InMemoryRateLimiter(java.time.Clock.systemUTC()), telemetry, 1.seconds, time)

    @Test
    fun `after a failure the primary is skipped for retryAfter, then tried by one request, and the outage ends on success`() =
        runBlocking<Unit> {
            primary.down.set(true)
            limiter.take("a", rate)
            List(5) { limiter.take("a", rate) }
            assertEquals(1, primary.asked.get(), "The primary was asked during the window")

            time += 1.seconds
            limiter.take("a", rate)
            assertEquals(2, primary.asked.get(), "The primary was not tried again after the window")

            primary.down.set(false)
            time += 1.seconds
            limiter.take("a", rate)
            limiter.take("a", rate)

            assertEquals(4, primary.asked.get())
            assertEquals(listOf(true, false), telemetry.degraded.toList())
            // Every decision made in memory counts: the first failure, the five skipped and the failed retry.
            assertEquals(7, telemetry.fallbacks.get())
        }

    @Test
    fun `while the primary works nothing is reported`() =
        runBlocking<Unit> {
            List(3) { limiter.take("a", rate) }

            assertEquals(3, primary.asked.get())
            assertEquals(emptyList(), telemetry.degraded.toList())
            assertEquals(0, telemetry.fallbacks.get())
        }

    @Test
    fun `claimTry asks while up, never inside the window, and moves the window on for the one request after it`() {
        val now = time.markNow()
        val down = primaryFailed(now, 1.seconds)

        assertEquals(PrimaryHealth.Up, PrimaryHealth.Up.claimTry(now, 1.seconds))
        assertNull(down.claimTry(now + 999.milliseconds, 1.seconds))
        assertEquals(PrimaryHealth.Down(now + 2.seconds), down.claimTry(now + 1.seconds, 1.seconds))
    }
}
