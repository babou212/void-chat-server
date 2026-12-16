package org.voidchat.common.security

import jakarta.servlet.http.HttpServletRequest
import org.springframework.security.core.Authentication
import org.springframework.security.oauth2.server.resource.web.authentication.BearerTokenAuthenticationConverter
import org.springframework.security.web.authentication.AuthenticationConverter
import org.springframework.security.web.servlet.util.matcher.PathPatternRequestMatcher
import org.springframework.security.web.util.matcher.OrRequestMatcher
import org.springframework.security.web.util.matcher.RequestMatcher

/** Matches the servlet requests for any of [routes]; with none, matches nothing. */
fun publicRoutesRequestMatcher(routes: List<PublicRoute>): RequestMatcher =
    if (routes.isEmpty()) {
        RequestMatcher { false }
    } else {
        OrRequestMatcher(routes.map { PathPatternRequestMatcher.withDefaults().matcher(it.method, it.path) })
    }

/** [TokenOutsideOpenRoutes] for the servlet stack: on [open] requests no bearer token is read. */
class ServletTokenOutsideOpenRoutes(
    private val open: RequestMatcher,
    private val delegate: AuthenticationConverter = BearerTokenAuthenticationConverter(),
) : AuthenticationConverter {
    override fun convert(request: HttpServletRequest): Authentication? = if (open.matches(request)) null else delegate.convert(request)
}
