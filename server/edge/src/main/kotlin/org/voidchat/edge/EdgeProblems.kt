package org.voidchat.edge

import org.slf4j.LoggerFactory
import org.springframework.boot.webflux.error.ErrorWebExceptionHandler
import org.springframework.core.Ordered
import org.springframework.http.HttpStatus
import org.springframework.web.ErrorResponse
import org.springframework.web.server.ServerWebExchange
import org.voidchat.common.web.Problem
import org.voidchat.common.web.ProblemException
import org.voidchat.common.web.problemOf
import org.voidchat.common.web.requestId
import org.voidchat.common.web.writeProblem
import reactor.core.publisher.Mono
import java.io.IOException
import java.util.concurrent.TimeoutException

/**
 * The problem an error that reached the edge of a request renders as. Pure. Edge's own errors come first, then the
 * chassis's mapping ([problemOf]):
 *
 * - a [ProblemException] anywhere in the causes (edge throws them, such as 413 `payload_too_large`): that problem;
 * - the service did not answer in time: 504 `upstream_timeout`;
 * - the service could not be reached, or closed the connection before answering (connection refused, premature
 *   close, unknown host, or no instance at all): 503 `upstream_unavailable`;
 * - no handler for the request, which at edge means no route: 404 `unknown_route`;
 * - anything else: as the chassis maps it.
 */
fun edgeProblemOf(error: Throwable): Problem {
    val causes = generateSequence(error) { it.cause }.take(MAX_CAUSES).toList()
    val status = (error as? ErrorResponse)?.statusCode?.value()
    return causes.firstNotNullOfOrNull { it as? ProblemException }?.problem
        ?: when {
            status == HttpStatus.GATEWAY_TIMEOUT.value() || causes.any(::isTimeout) -> UPSTREAM_TIMEOUT
            status == HttpStatus.SERVICE_UNAVAILABLE.value() || causes.any { it is IOException } -> UPSTREAM_UNAVAILABLE
            status == HttpStatus.NOT_FOUND.value() -> UNKNOWN_ROUTE
            else -> problemOf(error)
        }
}

/**
 * edge's error handler: every error as `application/problem+json`, as [edgeProblemOf] maps it. Declaring it makes the
 * chassis's handler back off. A failing service is an expected event and logged without a stack trace; any other
 * server error is logged with one, under the request id.
 */
class EdgeProblemHandler :
    ErrorWebExceptionHandler,
    Ordered {
    private val log = LoggerFactory.getLogger(EdgeProblemHandler::class.java)

    override fun handle(
        exchange: ServerWebExchange,
        ex: Throwable,
    ): Mono<Void> {
        if (exchange.response.isCommitted) return Mono.error(ex)
        val problem = edgeProblemOf(ex)
        when {
            problem.code == EdgeErrorCodes.UPSTREAM_UNAVAILABLE || problem.code == EdgeErrorCodes.UPSTREAM_TIMEOUT ->
                log.warn(
                    "Request {} {} {}: {} ({})",
                    exchange.requestId(),
                    exchange.request.method,
                    exchange.request.path,
                    problem.code,
                    ex.toString(),
                )
            problem.status >= SERVER_ERROR ->
                log.error(
                    "Request {} {} {} failed with {}",
                    exchange.requestId(),
                    exchange.request.method,
                    exchange.request.path,
                    problem.status,
                    ex,
                )
        }
        return exchange.writeProblem(problem)
    }

    /** Before Boot's default error handler (-1) and Spring's `WebFluxResponseStatusExceptionHandler` (0), as the chassis's. */
    override fun getOrder(): Int = -2

    private companion object {
        const val SERVER_ERROR = 500
    }
}

/** How deep [edgeProblemOf] looks into causes, so a cause cycle cannot loop. */
private const val MAX_CAUSES = 16

/** Spring Cloud Gateway's response timeout, Netty's read timeout, or a timeout operator's. */
private fun isTimeout(error: Throwable): Boolean =
    error is TimeoutException ||
        error is org.springframework.cloud.gateway.support.TimeoutException ||
        error is io.netty.handler.timeout.TimeoutException

private val UNKNOWN_ROUTE =
    Problem(HttpStatus.NOT_FOUND.value(), EdgeErrorCodes.UNKNOWN_ROUTE, "No route matches this address on this host.")

private val UPSTREAM_UNAVAILABLE =
    Problem(
        HttpStatus.SERVICE_UNAVAILABLE.value(),
        EdgeErrorCodes.UPSTREAM_UNAVAILABLE,
        "The service for this route cannot be reached. Try again later.",
    )

private val UPSTREAM_TIMEOUT =
    Problem(HttpStatus.GATEWAY_TIMEOUT.value(), EdgeErrorCodes.UPSTREAM_TIMEOUT, "The service for this route did not answer in time.")
