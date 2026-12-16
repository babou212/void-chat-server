package org.voidchat.common.security

import org.springframework.security.core.Authentication
import org.springframework.security.oauth2.server.resource.web.server.authentication.ServerBearerTokenAuthenticationConverter
import org.springframework.security.web.server.authentication.ServerAuthenticationConverter
import org.springframework.security.web.server.util.matcher.OrServerWebExchangeMatcher
import org.springframework.security.web.server.util.matcher.PathPatternParserServerWebExchangeMatcher
import org.springframework.security.web.server.util.matcher.ServerWebExchangeMatcher
import org.springframework.web.server.ServerWebExchange
import reactor.core.publisher.Mono

/** Matches the requests for any of [routes]; with none, matches nothing. */
fun publicRoutesMatcher(routes: List<PublicRoute>): ServerWebExchangeMatcher =
    if (routes.isEmpty()) {
        ServerWebExchangeMatcher { ServerWebExchangeMatcher.MatchResult.notMatch() }
    } else {
        OrServerWebExchangeMatcher(routes.map { PathPatternParserServerWebExchangeMatcher(it.path, it.method) })
    }

/**
 * Reads the bearer token as the framework does ([delegate]), except on [open] requests, where it reads nothing: the
 * request then goes on unauthenticated, as if it had no token, and an expired or bad token cannot turn an open route
 * into a 401. Edge's chain uses it for its open routes too.
 */
class TokenOutsideOpenRoutes(
    private val open: ServerWebExchangeMatcher,
    private val delegate: ServerAuthenticationConverter = ServerBearerTokenAuthenticationConverter(),
) : ServerAuthenticationConverter {
    override fun convert(exchange: ServerWebExchange): Mono<Authentication> =
        open.matches(exchange).flatMap { match -> if (match.isMatch) Mono.empty() else delegate.convert(exchange) }
}
