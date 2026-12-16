package org.voidchat.e2e

import io.opentelemetry.proto.trace.v1.Span.SpanKind
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.Test
import org.voidchat.common.observability.traceParentOf
import org.voidchat.common.testing.eventuallyFound
import java.util.UUID
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.time.Duration.Companion.seconds

/**
 * Tracing across the spine (VOID-011): every service exports its spans to [receiver], an OTLP receiver in the test,
 * and the test follows one ping through them by its trace id.
 */
class TraceTest : SpineTest(receiver.exportSettings()) {
    @AfterAll
    fun stopReceiver() = receiver.close()

    @Test
    fun `one trace shows a canary ping from the REST call through the outbox, Kafka, fanout and gateway delivery`() =
        runBlocking<Unit> {
            val token = tokenFor(newUserId())
            connectClient(spine.gatewayA.gatewayUrl).use { client ->
                client.identify(token)
                // The caller starts the trace, so the test knows its id.
                val traceId = newHex(TRACE_ID_LENGTH)

                val ping =
                    http.postPing(
                        spine.canary.url,
                        token,
                        "traced",
                        traceParent = traceParentOf(traceId, newHex(SPAN_ID_LENGTH), sampled = true),
                    )
                assertEquals(ping.id, client.nextPing(FIRST_DELIVERY_TIMEOUT).id)

                val trace = eventuallyFound(EXPORT_TIMEOUT) { receiver.spans().filter { it.traceId == traceId }.takeIf(::isComplete) }
                assertNotNull(
                    trace,
                    "The trace is missing a hop. Spans of trace $traceId: ${receiver.spans().filter { it.traceId == traceId }}",
                )
            }
        }

    /** Whether [spans] hold every hop of a ping, from the REST call to the gateway's delivery. */
    private fun isComplete(spans: List<ReceivedSpan>): Boolean = HOPS.all { hop -> spans.any(hop::matches) }

    /** A span the trace must hold: from [service], of [kind], and named [name] unless it is null. */
    private data class Hop(
        val service: String,
        val kind: SpanKind,
        val name: String? = null,
    ) {
        fun matches(span: ReceivedSpan): Boolean = span.service == service && span.kind == kind && (name == null || span.name == name)
    }

    private companion object {
        val receiver: OtlpReceiver = OtlpReceiver.start()

        val HOPS =
            listOf(
                // canary handles POST /api/v1/canary/pings.
                Hop("canary", SpanKind.SPAN_KIND_SERVER),
                // canary's relay publishes the row to canary.events.
                Hop("canary", SpanKind.SPAN_KIND_PRODUCER, "voidchat.outbox.publish"),
                // fanout consumes it.
                Hop("fanout", SpanKind.SPAN_KIND_CONSUMER),
                // fanout writes it to the node's inbox.
                Hop("fanout", SpanKind.SPAN_KIND_PRODUCER, "voidchat.fanout.inbox.publish"),
                // The node delivers it to the socket.
                Hop("gateway", SpanKind.SPAN_KIND_CONSUMER, "voidchat.gateway.deliver"),
            )

        const val TRACE_ID_LENGTH = 32
        const val SPAN_ID_LENGTH = 16

        // The first ping may wait for fanout's consumer group to settle and for every connection to open.
        val FIRST_DELIVERY_TIMEOUT = 60.seconds
        val EXPORT_TIMEOUT = 30.seconds

        /** [length] random lower-case hex digits, at most 32. */
        fun newHex(length: Int): String =
            UUID
                .randomUUID()
                .toString()
                .replace("-", "")
                .take(length)
    }
}
