package org.voidchat.edge.ratelimit

import arrow.core.Either
import arrow.core.raise.either
import arrow.core.raise.ensure
import arrow.core.raise.ensureNotNull
import kotlin.math.ceil
import kotlin.math.floor
import kotlin.math.min
import kotlin.time.Duration
import kotlin.time.Duration.Companion.microseconds
import kotlin.time.Instant

/** A limit of [limit] requests per [window], for example 5 per 5 s. */
data class Rate(
    val limit: Int,
    val window: Duration,
) {
    init {
        require(limit > 0) { "A rate's limit must be positive, was $limit" }
        require(window.isPositive()) { "A rate's window must be positive, was $window" }
    }

    override fun toString(): String = "$limit/$window"
}

/** [text] is not a rate: not a positive limit, a slash and a positive window. */
data class InvalidRate(
    val text: String,
) {
    /** What the configuration should say instead, for the startup failure. */
    fun describe(): String = "'$text' is not a rate: write limit/window, such as 5/5s or 3/1h"
}

/**
 * [text] as a [Rate]: a positive limit, a slash and a positive window in Kotlin's duration format, such as `50/1s`,
 * `5/5s`, `120/1m` or `3/1h`. Pure.
 */
fun parseRate(text: String): Either<InvalidRate, Rate> =
    either {
        val parts = text.trim().split('/')
        ensure(parts.size == 2) { InvalidRate(text) }
        val limit = ensureNotNull(parts[0].toIntOrNull()?.takeIf { it > 0 }) { InvalidRate(text) }
        val window = ensureNotNull(Duration.parseOrNull(parts[1])?.takeIf { it.isPositive() }) { InvalidRate(text) }
        Rate(limit, window)
    }

/** A bucket's tokens as of [updatedAt]. A bucket without a state is full. */
data class BucketState(
    val tokens: Double,
    val updatedAt: Instant,
)

/**
 * The outcome of taking from, or looking at, a bucket: whether a request may go ahead, the bucket's [limit], the
 * whole tokens [remaining] after it, how long until the bucket is full again ([resetAfter]) and until it holds a
 * whole token ([retryAfter], zero when it holds one).
 */
data class Decision(
    val allowed: Boolean,
    val limit: Int,
    val remaining: Int,
    val resetAfter: Duration,
    val retryAfter: Duration,
)

/**
 * Takes one token from a bucket of capacity [Rate.limit] that refills continuously at [Rate.limit] per [Rate.window]:
 * the request is allowed when the bucket holds a whole token. Pure. Returns the bucket's state at [now] and the
 * [Decision]. Time is counted in whole microseconds, and the arithmetic is written in the order of
 * `ratelimit/token-bucket.lua`, so Redis and this function decide alike.
 */
fun take(
    state: BucketState?,
    rate: Rate,
    now: Instant,
): Pair<BucketState, Decision> {
    val available = available(state, rate, now)
    val allowed = available >= 1.0
    val left = if (allowed) available - 1.0 else available
    return BucketState(left, now) to decision(allowed, left, rate)
}

/** What [take] would decide at [now], without taking. Pure. */
fun peek(
    state: BucketState?,
    rate: Rate,
    now: Instant,
): Decision = available(state, rate, now).let { decision(it >= 1.0, it, rate) }

/** The tokens in a bucket at [now]: its last count plus what has refilled since, at most the limit. */
private fun available(
    state: BucketState?,
    rate: Rate,
    now: Instant,
): Double {
    val limit = rate.limit.toDouble()
    if (state == null) return limit
    val elapsed = (now - state.updatedAt).inWholeMicroseconds.coerceAtLeast(0).toDouble()
    return min(limit, state.tokens + elapsed * rate.limit / rate.window.micros)
}

private fun decision(
    allowed: Boolean,
    tokens: Double,
    rate: Rate,
): Decision =
    Decision(
        allowed = allowed,
        limit = rate.limit,
        remaining = floor(tokens).toInt(),
        resetAfter = microsFor(rate.limit - tokens, rate),
        retryAfter = if (tokens >= 1.0) Duration.ZERO else microsFor(1.0 - tokens, rate),
    )

/** The time [tokens] take to refill, rounded up to the microsecond. */
private fun microsFor(
    tokens: Double,
    rate: Rate,
): Duration = ceil(tokens * rate.window.micros / rate.limit).toLong().microseconds

private val Duration.micros: Double get() = inWholeMicroseconds.toDouble()
