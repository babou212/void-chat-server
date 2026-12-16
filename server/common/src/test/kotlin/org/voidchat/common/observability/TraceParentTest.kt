package org.voidchat.common.observability

import arrow.core.left
import arrow.core.right
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter
import io.opentelemetry.sdk.trace.SdkTracerProvider
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull

class TraceParentTest {
    private val traceId = "4bf92f3577b34da6a3ce929d0e0e4736"
    private val spanId = "00f067aa0ba902b7"

    @Test
    fun `a traceparent is version 00, the trace id, the span id and the sampled flag`() {
        assertEquals("00-$traceId-$spanId-01", traceParentOf(traceId, spanId, sampled = true))
        assertEquals("00-$traceId-$spanId-00", traceParentOf(traceId, spanId, sampled = false))
    }

    @Test
    fun `what traceParentOf writes, parseTraceParent reads back`() {
        listOf(true, false).forEach { sampled ->
            assertEquals(TraceParent(traceId, spanId, sampled).right(), parseTraceParent(traceParentOf(traceId, spanId, sampled)))
        }
    }

    @Test
    fun `sampled is the lowest bit of the flags, the other bits are ignored`() {
        assertEquals(TraceParent(traceId, spanId, sampled = true).right(), parseTraceParent("00-$traceId-$spanId-03"))
        assertEquals(TraceParent(traceId, spanId, sampled = false).right(), parseTraceParent("00-$traceId-$spanId-02"))
    }

    @Test
    fun `values that are not four fields of lower-case hex of the right lengths are malformed`() {
        listOf(
            "",
            "garbage",
            "00-$traceId-$spanId",
            "00-$traceId-$spanId-01-00",
            "00-$traceId-$spanId-1",
            "00-${traceId.drop(1)}-$spanId-01",
            "00-$traceId-${spanId}0-01",
            "00-${traceId.uppercase()}-$spanId-01",
            "00-$traceId-$spanId-zz",
            " 00-$traceId-$spanId-01",
            "00_${traceId}_${spanId}_01",
        ).forEach { value -> assertEquals(TraceParentError.Malformed(value).left(), parseTraceParent(value), value) }
    }

    @Test
    fun `an all-zero trace id or span id is refused`() {
        val zeroTrace = "00-${"0".repeat(32)}-$spanId-01"
        val zeroSpan = "00-$traceId-${"0".repeat(16)}-01"

        assertEquals(TraceParentError.ZeroId(zeroTrace).left(), parseTraceParent(zeroTrace))
        assertEquals(TraceParentError.ZeroId(zeroSpan).left(), parseTraceParent(zeroSpan))
    }

    @Test
    fun `only version 00 is read`() {
        assertEquals(TraceParentError.UnsupportedVersion("01").left(), parseTraceParent("01-$traceId-$spanId-01"))
        assertEquals(TraceParentError.UnsupportedVersion("ff").left(), parseTraceParent("ff-$traceId-$spanId-01"))
    }

    @Test
    fun `the current traceparent is the current span's, and there is none outside a span`() {
        // A provider without a span processor hands out no-op tracers, whose spans have no ids.
        SdkTracerProvider.builder().addSpanProcessor(SimpleSpanProcessor.create(InMemorySpanExporter.create())).build().use { provider ->
            val span = provider.get("test").spanBuilder("current").startSpan()
            val inside = span.makeCurrent().use { currentTraceParent() }
            span.end()

            val context = span.spanContext
            assertEquals(traceParentOf(context.traceId, context.spanId, context.isSampled), inside)
            assertNull(currentTraceParent())
        }
    }
}
