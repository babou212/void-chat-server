package org.voidchat.fanout

import io.micrometer.core.instrument.Counter
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.observation.Observation
import io.micrometer.observation.ObservationRegistry
import io.micrometer.observation.transport.Kind
import io.micrometer.observation.transport.SenderContext
import org.apache.kafka.common.header.Header
import org.apache.kafka.common.header.Headers
import org.apache.kafka.common.header.internals.RecordHeaders
import org.voidchat.common.observability.observeSuspending

/**
 * fanout's own counters and spans. The consumer chassis already counts the records processed, retried and
 * dead-lettered, reports the consumer lag, and observes every delivery (a timer and a trace span that continues the
 * trace of the event's traceparent header).
 *
 * - `voidchat.fanout.inbox.written`, tagged `type` (the dispatch type): inbox records Kafka acknowledged, one per
 *   gateway node an event went to.
 * - `voidchat.fanout.routes.stale-removed`: routing registry members removed because their node no longer holds its
 *   slot under their epoch, or because they do not parse.
 * - `voidchat.fanout.routes.unroutable`: routing registry members skipped, each time an event's lookup meets them,
 *   because their node holds a slot that has no inbox partition. They stay in the registry.
 * - an observation `voidchat.fanout.inbox.publish` around the inbox writes of one event ([publishing]): a producer
 *   span in the trace of the event's delivery, whose traceparent the inbox records carry to the gateway nodes.
 */
class FanoutTelemetry(
    private val meters: MeterRegistry,
    private val observations: ObservationRegistry = ObservationRegistry.NOOP,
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

    /**
     * Runs [write] in a `voidchat.fanout.inbox.publish` producer span, a child of the current one (the event's
     * delivery), and hands it the headers for its records, read-only: the span's traceparent, when tracing is on.
     */
    suspend fun <A> publishing(write: suspend (List<Header>) -> A): A {
        val carrier = RecordHeaders()
        val observation = Observation.createNotStarted(INBOX_PUBLISH, { publishContext(carrier) }, observations).start()
        val headers = carrier.toList()
        return observation.observeSuspending { write(headers) }
    }

    /** Counts [count] stale members removed from the routing registry. */
    fun staleRemoved(count: Long) = staleRemoved.increment(count.toDouble())

    /** Counts [count] routing registry members skipped because their slot has no inbox partition. */
    fun unroutable(count: Int) = unroutable.increment(count.toDouble())

    companion object {
        const val INBOX_PUBLISH = "voidchat.fanout.inbox.publish"
        const val WRITTEN = "voidchat.fanout.inbox.written"
        const val STALE_REMOVED = "voidchat.fanout.routes.stale-removed"
        const val UNROUTABLE = "voidchat.fanout.routes.unroutable"
    }
}

/** A producer span's context whose traceparent goes into [headers]. */
private fun publishContext(headers: Headers): SenderContext<Headers> =
    SenderContext<Headers>(
        { carrier, key, value -> carrier?.add(key, value.encodeToByteArray()) },
        Kind.PRODUCER,
    ).apply { setCarrier(headers) }
