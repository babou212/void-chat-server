package org.voidchat.fanout

import io.micrometer.core.instrument.Counter
import io.micrometer.core.instrument.MeterRegistry

/**
 * fanout's own counters. The consumer chassis already counts the records processed, retried and dead-lettered, reports
 * the consumer lag, and observes every delivery (a timer and a trace span).
 *
 * - `voidchat.fanout.inbox.written`, tagged `type` (the dispatch type): inbox records Kafka acknowledged, one per
 *   gateway node an event went to.
 * - `voidchat.fanout.routes.stale-removed`: routing registry members removed because their node no longer holds its
 *   slot under their epoch, or because they do not parse.
 * - `voidchat.fanout.routes.unroutable`: routing registry members skipped, each time an event's lookup meets them,
 *   because their node holds a slot that has no inbox partition. They stay in the registry.
 */
class FanoutTelemetry(
    private val meters: MeterRegistry,
) {
    private val staleRemoved =
        Counter
            .builder(STALE_REMOVED)
            .description("Routing registry members removed as stale")
            .register(meters)

    private val unroutable =
        Counter
            .builder(UNROUTABLE)
            .description("Routing registry members skipped because their slot has no inbox partition")
            .register(meters)

    /** Counts one inbox record of dispatch [type] that Kafka acknowledged. */
    fun written(type: String) =
        Counter
            .builder(WRITTEN)
            .description("Inbox records written to gateway nodes and acknowledged")
            .tag("type", type)
            .register(meters)
            .increment()

    /** Counts [count] stale members removed from the routing registry. */
    fun staleRemoved(count: Long) = staleRemoved.increment(count.toDouble())

    /** Counts [count] routing registry members skipped because their slot has no inbox partition. */
    fun unroutable(count: Int) = unroutable.increment(count.toDouble())

    companion object {
        const val WRITTEN = "voidchat.fanout.inbox.written"
        const val STALE_REMOVED = "voidchat.fanout.routes.stale-removed"
        const val UNROUTABLE = "voidchat.fanout.routes.unroutable"
    }
}
