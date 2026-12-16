package org.voidchat.common.security

import org.springframework.http.HttpStatus
import org.springframework.http.server.reactive.ServerHttpResponseDecorator
import org.springframework.security.access.AccessDeniedException
import org.springframework.security.core.AuthenticationException
import org.springframework.security.oauth2.core.OAuth2AuthenticationException
import org.springframework.security.oauth2.server.resource.BearerTokenErrorCodes
import org.springframework.security.oauth2.server.resource.web.access.server.BearerTokenServerAccessDeniedHandler
import org.springframework.security.oauth2.server.resource.web.server.BearerTokenServerAuthenticationEntryPoint
import org.springframework.security.web.server.ServerAuthenticationEntryPoint
import org.springframework.security.web.server.authorization.ServerAccessDeniedHandler
import org.springframework.web.server.ServerWebExchange
import org.voidchat.common.web.CommonErrorCodes
import org.voidchat.common.web.Problem
import org.voidchat.common.web.writeProblem
import reactor.core.publisher.Mono

/**
 * The problem a failed authentication renders as: 401 `unauthenticated` when the request has no token, and the
 * bearer error the framework reports otherwise (401 `invalid_token`, 400 `invalid_request`).
 */
fun authenticationProblem(error: AuthenticationException): Problem =
    when ((error as? OAuth2AuthenticationException)?.error?.errorCode) {
        null -> UNAUTHENTICATED
        BearerTokenErrorCodes.INVALID_REQUEST -> INVALID_REQUEST
        BearerTokenErrorCodes.INSUFFICIENT_SCOPE -> INSUFFICIENT_SCOPE
        else -> INVALID_TOKEN
    }

/**
 * Answers a request that failed authentication. The framework's [BearerTokenServerAuthenticationEntryPoint] sets
 * the status and the RFC 6750 `WWW-Authenticate: Bearer` header; this adds the problem body ([authenticationProblem]).
 */
class ProblemAuthenticationEntryPoint(
    private val delegate: ServerAuthenticationEntryPoint = BearerTokenServerAuthenticationEntryPoint(),
) : ServerAuthenticationEntryPoint {
    override fun commence(
        exchange: ServerWebExchange,
        ex: AuthenticationException,
    ): Mono<Void> =
        delegate.commence(exchange.holdingCompletion(), ex).then(Mono.defer { exchange.writeProblem(authenticationProblem(ex)) })
}

/**
 * Answers an authenticated request a rule refused. The framework's [BearerTokenServerAccessDeniedHandler] sets 403
 * and `WWW-Authenticate: Bearer error="insufficient_scope"`; this adds the problem body, 403 `insufficient_scope`.
 */
class ProblemAccessDeniedHandler(
    private val delegate: ServerAccessDeniedHandler = BearerTokenServerAccessDeniedHandler(),
) : ServerAccessDeniedHandler {
    override fun handle(
        exchange: ServerWebExchange,
        denied: AccessDeniedException,
    ): Mono<Void> = delegate.handle(exchange.holdingCompletion(), denied).then(Mono.defer { exchange.writeProblem(INSUFFICIENT_SCOPE) })
}

/**
 * This exchange with a response whose `setComplete()` does nothing: the framework's handlers set the status and
 * headers and then complete the response, which would leave no room for a body.
 */
private fun ServerWebExchange.holdingCompletion(): ServerWebExchange =
    mutate()
        .response(
            object : ServerHttpResponseDecorator(response) {
                override fun setComplete(): Mono<Void> = Mono.empty()
            },
        ).build()

/** 401 `unauthenticated`: the request carries no bearer token. Shared with the servlet entry point. */
internal val UNAUTHENTICATED =
    Problem(HttpStatus.UNAUTHORIZED.value(), CommonErrorCodes.UNAUTHENTICATED, "This request needs a bearer token.")

/** 401 `invalid_token`: the token is malformed, expired or not ours. */
internal val INVALID_TOKEN =
    Problem(HttpStatus.UNAUTHORIZED.value(), CommonErrorCodes.INVALID_TOKEN, "The access token is invalid or has expired.")

/** 400 `invalid_request`: the request carries its token more than once. */
internal val INVALID_REQUEST =
    Problem(HttpStatus.BAD_REQUEST.value(), CommonErrorCodes.INVALID_REQUEST, "The request must carry exactly one bearer token.")

/** 403 `insufficient_scope`: the token does not grant the scope the route needs. Shared with the servlet handler. */
internal val INSUFFICIENT_SCOPE =
    Problem(
        HttpStatus.FORBIDDEN.value(),
        CommonErrorCodes.INSUFFICIENT_SCOPE,
        "The access token does not grant the scope this request needs.",
    )
