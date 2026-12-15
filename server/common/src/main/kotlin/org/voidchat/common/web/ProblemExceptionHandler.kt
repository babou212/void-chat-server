package org.voidchat.common.web

import org.slf4j.LoggerFactory
import org.springframework.boot.webflux.error.ErrorWebExceptionHandler
import org.springframework.core.Ordered
import org.springframework.http.HttpStatusCode
import org.springframework.http.MediaType
import org.springframework.web.server.ServerWebExchange
import org.voidchat.protocol.ProblemBody
import org.voidchat.protocol.ProtocolJson
import reactor.core.publisher.Mono

/**
 * Renders every error that reaches the edge of a request as `application/problem+json`, as [problemOf] maps it.
 * Ordered before Boot's own handler, which backs off since this is an [ErrorWebExceptionHandler]. An unexpected
 * error is logged with its stack trace and the request id; the caller only sees `internal_error`.
 */
class ProblemExceptionHandler :
    ErrorWebExceptionHandler,
    Ordered {
    private val log = LoggerFactory.getLogger(ProblemExceptionHandler::class.java)

    override fun handle(
        exchange: ServerWebExchange,
        ex: Throwable,
    ): Mono<Void> {
        if (exchange.response.isCommitted) return Mono.error(ex)
        val problem = problemOf(ex)
        if (problem.status >= SERVER_ERROR && ex !is ProblemException) {
            log.error(
                "Request {} {} {} failed with {}",
                exchange.requestId(),
                exchange.request.method,
                exchange.request.path.value(),
                problem.status,
                ex,
            )
        }
        return exchange.writeProblem(problem)
    }

    override fun getOrder(): Int = ORDER

    companion object {
        /** Before Boot's default error handler (-1) and Spring's `WebFluxResponseStatusExceptionHandler` (0). */
        const val ORDER: Int = -2
        private const val SERVER_ERROR = 500
    }
}

/**
 * Writes [problem] as the response, with [ProtocolJson], keeping the headers already set (such as
 * `WWW-Authenticate` and `X-Request-Id`). The instance is the request's path.
 */
fun ServerWebExchange.writeProblem(problem: Problem): Mono<Void> {
    val body = problem.toBody(instance = request.path.value())
    val bytes = ProtocolJson.encodeToString(ProblemBody.serializer(), body).encodeToByteArray()
    response.statusCode = HttpStatusCode.valueOf(problem.status)
    problem.headers.forEach { (name, values) -> response.headers.put(name, values) }
    response.headers.contentType = MediaType.APPLICATION_PROBLEM_JSON
    return response.writeWith(Mono.fromSupplier { response.bufferFactory().wrap(bytes) })
}
