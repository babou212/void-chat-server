package org.voidchat.gateway

import io.micrometer.core.instrument.Counter
import io.micrometer.core.instrument.Gauge
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.observation.Observation
import io.micrometer.observation.ObservationRegistry
import io.micrometer.observation.transport.Kind
import org.voidchat.common.observability.continuingTrace
import org.voidchat.gateway.node.InboxOutcome
import java.util.function.Supplier

/**
 * Metrics and trace spans of a gateway node:
 *
 * - `voidchat.gateway.sessions` and `voidchat.gateway.connections`: sessions held (attached or not) and open sockets.
 * - `voidchat.gateway.frames.delivered`: DISPATCH frames queued on a socket, replays included.
 * - `voidchat.gateway.inbox.duplicates`: inbox records dropped because their event id was delivered before.
 * - `voidchat.gateway.inbox.unparseable`: inbox records skipped because they could not be read.
 * - `voidchat.gateway.inbox.poll.failures`: polls of the inbox partition that failed.
 * - `voidchat.gateway.inbox.consumers.replaced`: inbox consumers given up on and made anew; each costs the node its slot.
 * - `voidchat.gateway.sessions.expired` and `voidchat.gateway.routes.removed`: sessions the expiry sweep removed, and
 *   the route entries it removed with them.
 * - `voidchat.gateway.closes`, tagged `code`: sockets the server closed, by close code.
 * - an observation `voidchat.gateway.deliver` around each inbox record the node handles, tagged with its `outcome`:
 *   a consumer span that continues the trace of the record's traceparent header, so it ends the trace of the change
 *   that caused the event; and one `voidchat.gateway.sweep` around each expiry sweep. Each becomes a span when
 *   tracing is on.
 *
 * Slot lease rounds are reported through the chassis's `LeaseTelemetry` under the lease `gateway-slot`.
 */
class GatewayTelemetry(
    private val meters: MeterRegistry,
    private val observations: ObservationRegistry,
) {
    private val framesDelivered =
        Counter
            .builder("voidchat.gateway.frames.delivered")
            .description("DISPATCH frames queued on a socket, replays included")
            .register(meters)

    private val duplicates =
        Counter
            .builder("voidchat.gateway.inbox.duplicates")
            .description("Inbox records dropped because their event id was delivered before")
            .register(meters)

    private val unparseable =
        Counter
            .builder("voidchat.gateway.inbox.unparseable")
            .description("Inbox records skipped because they could not be read")
            .register(meters)

    private val pollFailures =
        Counter
            .builder("voidchat.gateway.inbox.poll.failures")
            .description("Polls of the inbox partition that failed")
            .register(meters)

    private val consumersReplaced =
        Counter
            .builder("voidchat.gateway.inbox.consumers.replaced")
            .description("Inbox consumers given up on and made anew, each of which costs the node its slot")
            .register(meters)

    private val sessionsExpired =
        Counter
            .builder("voidchat.gateway.sessions.expired")
            .description("Sessions the expiry sweep removed")
            .register(meters)

    private val routesRemoved =
        Counter
            .builder("voidchat.gateway.routes.removed")
            .description("Route entries the expiry sweep removed with the last session of their user")
            .register(meters)

    /** Reports [sessions] and [connections] as gauges, read whenever the registry asks. */
    fun watch(
        sessions: () -> Int,
        connections: () -> Int,
    ) {
        Gauge.builder(SESSIONS) { sessions() }.description("Sessions held by this node, attached or not").register(meters)
        Gauge.builder(CONNECTIONS) { connections() }.description("Open WebSocket connections").register(meters)
    }

    fun frameDelivered() = framesDelivered.increment()

    fun unparseableRecord() = unparseable.increment()

    fun pollFailed() = pollFailures.increment()

    fun consumerReplaced() = consumersReplaced.increment()

    fun closed(code: Int) = meters.counter(CLOSES, CODE_TAG, code.toString()).increment()

    /**
     * Observes [handle], the delivery of one inbox record whose [outcome] is already decided, in the trace
     * [traceParent] names, if any; a duplicate is counted.
     */
    fun <A> deliver(
        outcome: InboxOutcome,
        traceParent: String?,
        handle: () -> A,
    ): A {
        if (outcome == InboxOutcome.DUPLICATE) duplicates.increment()
        return Observation
            .createNotStarted(DELIVER, { continuingTrace(traceParent, Kind.CONSUMER) }, observations)
            .lowCardinalityKeyValue(OUTCOME_TAG, outcome.tag)
            .observe(Supplier { handle() })
    }

    /** Observes [handle], one expiry sweep. */
    fun <A> sweep(handle: () -> A): A =
        Observation
            .createNotStarted(SWEEP, observations)
            .contextualName("gateway expiry sweep")
            .observe(Supplier { handle() })

    /** Counts what one expiry sweep removed: [sessions] and the [routes] entries that went with them. */
    fun swept(
        sessions: Int,
        routes: Int,
    ) {
        sessionsExpired.increment(sessions.toDouble())
        routesRemoved.increment(routes.toDouble())
    }

    companion object {
        const val SESSIONS = "voidchat.gateway.sessions"
        const val CONNECTIONS = "voidchat.gateway.connections"
        const val CLOSES = "voidchat.gateway.closes"
        const val DELIVER = "voidchat.gateway.deliver"
        const val SWEEP = "voidchat.gateway.sweep"
        const val CODE_TAG = "code"
        const val OUTCOME_TAG = "outcome"
    }
}
