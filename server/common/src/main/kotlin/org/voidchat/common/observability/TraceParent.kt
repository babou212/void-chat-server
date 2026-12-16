package org.voidchat.common.observability

import arrow.core.Either
import arrow.core.left
import arrow.core.right
import io.micrometer.observation.transport.Kind
import io.micrometer.observation.transport.ReceiverContext
import io.opentelemetry.api.trace.Span

/**
 * The header that carries a W3C trace context (`traceparent`) on a Kafka record, as on an HTTP request: the outbox
 * relay, the consumers and fanout's inbox writes put it on their records, and the consumers continue the trace it
 * names.
 */
const val TRACE_PARENT_HEADER: String = "traceparent"

/** A W3C trace context, read from a `traceparent` value: the trace, the span to continue it from, and whether it is sampled. */
data class TraceParent(
    val traceId: String,
    val spanId: String,
    val sampled: Boolean,
)

/** Why a `traceparent` value cannot be read. */
sealed interface TraceParentError {
    /** [value] is not four dash-separated fields of lower-case hex, of 2, 32, 16 and 2 digits. */
    data class Malformed(
        val value: String,
    ) : TraceParentError

    /** The value is of [version], not 00, the only version defined. */
    data class UnsupportedVersion(
        val version: String,
    ) : TraceParentError

    /** The trace id or the span id of [value] is all zeros, which the format reserves for an invalid id. */
    data class ZeroId(
        val value: String,
    ) : TraceParentError
}

/**
 * The `traceparent` value of a span: version 00, its [traceId] (32 lower-case hex digits) and [spanId] (16), and the
 * sampled flag. Pure.
 */
fun traceParentOf(
    traceId: String,
    spanId: String,
    sampled: Boolean,
): String = "$VERSION-$traceId-$spanId-${if (sampled) SAMPLED else NOT_SAMPLED}"

/** The trace context a `traceparent` [value] names, or why it names none. Of the flags only `sampled` is read. Pure. */
fun parseTraceParent(value: String): Either<TraceParentError, TraceParent> {
    val fields = TRACE_PARENT.matchEntire(value)?.groupValues ?: return TraceParentError.Malformed(value).left()
    val (version, traceId, spanId, flags) = fields.drop(1)
    return when {
        version != VERSION -> TraceParentError.UnsupportedVersion(version).left()
        traceId.all { it == '0' } || spanId.all { it == '0' } -> TraceParentError.ZeroId(value).left()
        else -> TraceParent(traceId, spanId, sampled = flags.toInt(HEX) and SAMPLED_BIT != 0).right()
    }
}

/**
 * The `traceparent` of the span current on this thread, or null outside any span. Read through OpenTelemetry, which
 * Micrometer Tracing makes the current span whenever an observation is in scope: a request handler, a consumer's
 * delivery, a coroutine that carries Spring's `PropagationContextElement`.
 */
fun currentTraceParent(): String? =
    Span
        .current()
        .spanContext
        .takeIf { it.isValid }
        ?.let { traceParentOf(it.traceId, it.spanId, it.isSampled) }

/**
 * The context of an observation whose span continues the trace [traceParent] names, as a span of [kind]: a consumer
 * delivering a record that carried it, or a producer publishing an event appended in it. With tracing on, Micrometer
 * Tracing reads [traceParent] as the carrier's only header and makes the span a child of the span it names; a null
 * [traceParent] starts a new trace.
 */
fun continuingTrace(
    traceParent: String?,
    kind: Kind,
): ReceiverContext<String> =
    // The carrier is the header's value, empty when there is none.
    ReceiverContext<String>({ carrier, key -> carrier.takeIf { key == TRACE_PARENT_HEADER && it.isNotEmpty() } }, kind).apply {
        setCarrier(traceParent.orEmpty())
    }

private const val VERSION = "00"
private const val SAMPLED = "01"
private const val NOT_SAMPLED = "00"
private const val SAMPLED_BIT = 1
private const val HEX = 16
private val TRACE_PARENT = Regex("([0-9a-f]{2})-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})")
