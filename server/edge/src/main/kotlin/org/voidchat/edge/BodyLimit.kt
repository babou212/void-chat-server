package org.voidchat.edge

import org.springframework.core.Ordered
import org.springframework.core.io.buffer.DataBuffer
import org.springframework.core.io.buffer.DataBufferUtils
import org.springframework.http.HttpStatus
import org.springframework.http.server.reactive.ServerHttpRequestDecorator
import org.springframework.util.unit.DataSize
import org.springframework.web.server.ServerWebExchange
import org.springframework.web.server.WebFilter
import org.springframework.web.server.WebFilterChain
import org.voidchat.common.web.ProblemException
import org.voidchat.common.web.problem
import org.voidchat.common.web.writeProblem
import reactor.core.publisher.Flux
import reactor.core.publisher.Mono

/** The 413 `payload_too_large` problem for a body over [maxBody]. */
fun payloadTooLarge(maxBody: DataSize): ProblemException =
    problem(HttpStatus.CONTENT_TOO_LARGE, EdgeErrorCodes.PAYLOAD_TOO_LARGE, "The request body is larger than $maxBody.")

/** True when a body that declares [contentLength] bytes (-1 when it declares none) is over [maxBody]. Pure. */
fun declaresTooMuch(
    contentLength: Long,
    maxBody: DataSize,
): Boolean = contentLength > maxBody.toBytes()

/**
 * [body] as it streams, failing with [tooLarge] once more than [maxBytes] have passed; the buffer that went over is
 * released. The running total is carried along the stream itself, so each subscription counts on its own.
 */
fun limitBody(
    body: Flux<DataBuffer>,
    maxBytes: Long,
    tooLarge: () -> Throwable,
): Flux<DataBuffer> =
    body
        .scan(Counted(0, null)) { counted, buffer -> Counted(counted.total + buffer.readableByteCount(), buffer) }
        .skip(1)
        .handle { counted, sink ->
            val buffer = checkNotNull(counted.buffer)
            if (counted.total > maxBytes) {
                DataBufferUtils.release(buffer)
                sink.error(tooLarge())
            } else {
                sink.next(buffer)
            }
        }

/** A buffer of a body and the bytes seen up to and including it. */
private data class Counted(
    val total: Long,
    val buffer: DataBuffer?,
)

/**
 * Refuses request bodies over `voidchat.edge.max-body` with 413 `payload_too_large`. A body that declares its length
 * is refused before any service is contacted; one without (chunked) is counted as it streams to the service and the
 * request fails at the limit, which the error handler answers with the same problem. It runs before security, so an
 * oversized body is turned away without reading its token.
 */
class BodyLimitWebFilter(
    private val maxBody: DataSize,
) : WebFilter,
    Ordered {
    override fun filter(
        exchange: ServerWebExchange,
        chain: WebFilterChain,
    ): Mono<Void> =
        if (declaresTooMuch(exchange.request.headers.contentLength, maxBody)) {
            exchange.writeProblem(payloadTooLarge(maxBody).problem)
        } else {
            chain.filter(exchange.mutate().request(CountedBodyRequest(exchange, maxBody)).build())
        }

    /** Just after the request id, which every answer carries. */
    override fun getOrder(): Int = Ordered.HIGHEST_PRECEDENCE + 10

    private class CountedBodyRequest(
        exchange: ServerWebExchange,
        private val maxBody: DataSize,
    ) : ServerHttpRequestDecorator(exchange.request) {
        override fun getBody(): Flux<DataBuffer> = limitBody(super.getBody(), maxBody.toBytes()) { payloadTooLarge(maxBody) }
    }
}
