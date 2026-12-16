package org.voidchat.e2e

import arrow.core.Either
import com.google.protobuf.ByteString
import com.sun.net.httpserver.HttpExchange
import com.sun.net.httpserver.HttpServer
import io.opentelemetry.proto.collector.trace.v1.ExportTraceServiceRequest
import io.opentelemetry.proto.collector.trace.v1.ExportTraceServiceResponse
import io.opentelemetry.proto.trace.v1.Span
import java.io.InputStream
import java.net.InetAddress
import java.net.InetSocketAddress
import java.net.URI
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.zip.GZIPInputStream

/** A span as a service exported it: the [service] that sent it, its ids in lower-case hex, its [name] and its [kind]. */
data class ReceivedSpan(
    val service: String,
    val traceId: String,
    val spanId: String,
    val parentSpanId: String,
    val name: String,
    val kind: Span.SpanKind,
)

/**
 * An OTLP/HTTP trace receiver on a free port of localhost, standing in for the OpenTelemetry collector: it takes what
 * the services' exporters POST to `/v1/traces` (protobuf, as Boot's exporter sends it) and keeps every span, for a
 * test to read with [spans]. Close it when done.
 */
class OtlpReceiver private constructor(
    private val server: HttpServer,
    private val received: ConcurrentLinkedQueue<ReceivedSpan>,
) : AutoCloseable {
    /** Where exporters send their spans. */
    val endpoint: URI get() = URI("http://localhost:${server.address.port}$TRACES_PATH")

    /** Every span received so far. */
    fun spans(): List<ReceivedSpan> = received.toList()

    /** The settings that switch a service's export on and point it here, exporting a span soon after it ends. */
    fun exportSettings(): Map<String, String> =
        mapOf(
            "voidchat.observability.export" to "true",
            "management.opentelemetry.tracing.export.otlp.endpoint" to endpoint.toString(),
            "management.opentelemetry.tracing.export.schedule-delay" to "200ms",
        )

    override fun close() = server.stop(0)

    companion object {
        private const val TRACES_PATH = "/v1/traces"
        private const val HTTP_OK = 200
        private const val HTTP_BAD_REQUEST = 400
        private const val HTTP_BAD_METHOD = 405

        /** Starts a receiver; the spans it receives are kept in memory until it is closed. */
        fun start(): OtlpReceiver {
            // Mutable on purpose: it records what the services sent.
            val received = ConcurrentLinkedQueue<ReceivedSpan>()
            val server = HttpServer.create(InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0)
            server.createContext(TRACES_PATH) { exchange -> exchange.use { answer(it, received) } }
            server.start()
            return OtlpReceiver(server, received)
        }

        private fun answer(
            exchange: HttpExchange,
            received: ConcurrentLinkedQueue<ReceivedSpan>,
        ) {
            if (exchange.requestMethod != "POST") {
                exchange.sendResponseHeaders(HTTP_BAD_METHOD, -1)
                return
            }
            Either
                .catch {
                    ExportTraceServiceRequest.parseFrom(
                        exchange.requestBody.decoded(exchange.requestHeaders.getFirst("Content-Encoding")),
                    )
                }.fold(
                    ifLeft = { exchange.sendResponseHeaders(HTTP_BAD_REQUEST, -1) },
                    ifRight = { request ->
                        received.addAll(receivedSpans(request))
                        val body = ExportTraceServiceResponse.getDefaultInstance().toByteArray()
                        exchange.responseHeaders.set("Content-Type", "application/x-protobuf")
                        exchange.sendResponseHeaders(HTTP_OK, body.size.toLong().takeIf { it > 0 } ?: -1)
                        exchange.responseBody.write(body)
                    },
                )
        }

        private fun InputStream.decoded(encoding: String?): InputStream = if (encoding == "gzip") GZIPInputStream(this) else this
    }
}

/** The spans of an OTLP export [request], each with the `service.name` of the resource that sent it. Pure. */
fun receivedSpans(request: ExportTraceServiceRequest): List<ReceivedSpan> =
    request.resourceSpansList.flatMap { resourceSpans ->
        val service =
            resourceSpans.resource.attributesList
                .find { it.key == "service.name" }
                ?.value
                ?.stringValue
                .orEmpty()
        resourceSpans.scopeSpansList
            .flatMap { it.spansList }
            .map { span -> ReceivedSpan(service, span.traceId.hex(), span.spanId.hex(), span.parentSpanId.hex(), span.name, span.kind) }
    }

private fun ByteString.hex(): String = toByteArray().joinToString("") { "%02x".format(it) }
