package org.voidchat.edge.ratelimit

import java.time.Clock
import java.util.concurrent.ConcurrentHashMap
import kotlin.time.Instant
import kotlin.time.toKotlinInstant

/**
 * Buckets in this instance's memory, decided by [take] and [peek] on [clock]: what edge falls back to when Redis
 * cannot be reached, with the same numbers, so each instance allows the full rate on its own. Once there are more
 * than [maxBuckets], it drops the buckets [evictions] names, so a flood of addresses cannot grow memory without bound.
 */
class InMemoryRateLimiter(
    private val clock: Clock,
    private val maxBuckets: Int = DEFAULT_MAX_BUCKETS,
) : RateLimiter {
    private val buckets = ConcurrentHashMap<String, StoredBucket>()

    override suspend fun take(
        key: String,
        rate: Rate,
    ): Decision {
        val now = now()
        val bucket =
            buckets.compute(key) { _, current ->
                take(current?.state, rate, now).let { (state, decision) ->
                    StoredBucket(state, rate, decision)
                }
            }
        if (buckets.size > maxBuckets) buckets.keys.removeAll(evictions(buckets, now, maxBuckets))
        return checkNotNull(bucket).decision
    }

    override suspend fun peek(
        key: String,
        rate: Rate,
    ): Decision = peek(buckets[key]?.state, rate, now())

    private fun now(): Instant = clock.instant().toKotlinInstant()

    /** How many buckets it holds. */
    internal fun size(): Int = buckets.size

    companion object {
        /** Enough for the clients one instance serves for a minute or two of an outage. */
        const val DEFAULT_MAX_BUCKETS: Int = 100_000
    }
}

/** A bucket in memory: its state, its rate (to tell when it is full), and the decision of its last take. */
internal data class StoredBucket(
    val state: BucketState,
    val rate: Rate,
    val decision: Decision,
)

/**
 * The keys of [buckets] to drop at [now] when there are more than [maxBuckets]: every bucket that is full again (the
 * same as a missing one), then the least recently used ones until a tenth of the room is free. Pure. Least recently
 * used first, so a flood of new addresses does not reset the buckets of the clients still sending.
 */
internal fun evictions(
    buckets: Map<String, StoredBucket>,
    now: Instant,
    maxBuckets: Int,
): Set<String> {
    val (full, live) = buckets.entries.partition { (_, bucket) -> peek(bucket.state, bucket.rate, now).remaining >= bucket.rate.limit }
    val excess = live.size - maxBuckets * KEPT_AFTER_SWEEP / SWEEP_SCALE
    val leastRecentlyUsed = live.sortedBy { (_, bucket) -> bucket.state.updatedAt }.take(excess.coerceAtLeast(0))
    return (full + leastRecentlyUsed).map { it.key }.toSet()
}

private const val KEPT_AFTER_SWEEP = 9
private const val SWEEP_SCALE = 10
