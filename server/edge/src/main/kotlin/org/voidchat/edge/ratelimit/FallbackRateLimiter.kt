package org.voidchat.edge.ratelimit

import arrow.core.Either
import org.slf4j.LoggerFactory
import java.util.concurrent.atomic.AtomicReference
import kotlin.time.ComparableTimeMark
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds
import kotlin.time.TimeSource

/** Whether [FallbackRateLimiter] asks its primary (Redis), as its outages come and go. */
sealed interface PrimaryHealth {
    /** The primary answers: every request asks it. */
    data object Up : PrimaryHealth

    /** The primary failed: requests decide in memory until [until], when one request tries it again. */
    data class Down(
        val until: ComparableTimeMark,
    ) : PrimaryHealth
}

/**
 * The health after a request at [now] claims a try of the primary, or null when it must decide in memory. Pure. While
 * the primary is up nothing changes. Once an outage's window has passed, the first request to claim it moves the
 * window [retryAfter] on and tries alone, so the others stay in memory rather than all wait on a primary that may
 * still be down; if that request never finishes, the next window lets another try.
 */
fun PrimaryHealth.claimTry(
    now: ComparableTimeMark,
    retryAfter: Duration,
): PrimaryHealth? =
    when (this) {
        PrimaryHealth.Up -> this
        is PrimaryHealth.Down -> if (now >= until) PrimaryHealth.Down(now + retryAfter) else null
    }

/** The health after the primary failed at [now]: down, and not tried again for [retryAfter]. Pure. */
fun primaryFailed(
    now: ComparableTimeMark,
    retryAfter: Duration,
): PrimaryHealth = PrimaryHealth.Down(now + retryAfter)

/**
 * Limits with [primary] (Redis), and with [fallback] (in memory) when [primary] fails or times out. After a failure
 * it skips [primary] for [retryAfter], so an outage costs one timeout a second rather than one per request, and then
 * a single request tries it again ([claimTry]); the first success ends the outage. Every decision made by [fallback]
 * counts in [RateLimitTelemetry.fallback], and [RateLimitTelemetry.degraded] is on for the outage.
 */
class FallbackRateLimiter(
    private val primary: RateLimiter,
    private val fallback: RateLimiter,
    private val telemetry: RateLimitTelemetry,
    private val retryAfter: Duration = DEFAULT_RETRY_AFTER,
    private val time: TimeSource.WithComparableMarks = TimeSource.Monotonic,
) : RateLimiter {
    private val health = AtomicReference<PrimaryHealth>(PrimaryHealth.Up)

    override suspend fun take(
        key: String,
        rate: Rate,
    ): Decision = decide { it.take(key, rate) }

    override suspend fun peek(
        key: String,
        rate: Rate,
    ): Decision = decide { it.peek(key, rate) }

    private suspend fun decide(call: suspend (RateLimiter) -> Decision): Decision {
        val fromPrimary = if (claimsTry()) Either.catch { call(primary) }.onLeft(::failed).getOrNull() else null
        return fromPrimary?.also { recovered() } ?: call(fallback).also { telemetry.fallback() }
    }

    /** True when this request asks [primary]: always while it is up, and during an outage only the one that claims the try. */
    private fun claimsTry(): Boolean {
        val current = health.get()
        val claimed = current.claimTry(time.markNow(), retryAfter)
        return claimed != null && (claimed == current || health.compareAndSet(current, claimed))
    }

    private fun failed(error: Throwable) {
        if (health.getAndSet(primaryFailed(time.markNow(), retryAfter)) == PrimaryHealth.Up) {
            log.warn("Redis failed, so rate limits are kept in memory per instance until it answers again", error)
            telemetry.degraded(true)
        }
    }

    private fun recovered() {
        if (health.get() != PrimaryHealth.Up && health.getAndSet(PrimaryHealth.Up) != PrimaryHealth.Up) {
            log.info("Redis answers again, so rate limits are shared again")
            telemetry.degraded(false)
        }
    }

    companion object {
        /** How long to decide in memory after Redis failed, before trying it again. */
        val DEFAULT_RETRY_AFTER: Duration = 1.seconds

        private val log = LoggerFactory.getLogger(FallbackRateLimiter::class.java)
    }
}
