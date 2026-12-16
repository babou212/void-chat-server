package org.voidchat.e2e

import kotlin.time.Duration

/** The [median] and the largest ([max]) of a set of latencies. */
data class LatencySummary(
    val median: Duration,
    val max: Duration,
)

/** The [LatencySummary] of these latencies, of which there must be at least one. An even count has the middle two's mean as median. */
fun List<Duration>.summary(): LatencySummary {
    require(isNotEmpty()) { "No latencies to summarize" }
    val sorted = sorted()
    val middle = sorted.size / 2
    val median = if (sorted.size % 2 == 1) sorted[middle] else (sorted[middle - 1] + sorted[middle]) / 2
    return LatencySummary(median, sorted.last())
}
