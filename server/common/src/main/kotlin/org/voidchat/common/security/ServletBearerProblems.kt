package org.voidchat.common.security

import jakarta.servlet.http.HttpServletRequest
import jakarta.servlet.http.HttpServletResponse
import jakarta.servlet.http.HttpServletResponseWrapper
import org.springframework.http.HttpHeaders
import org.springframework.security.access.AccessDeniedException
import org.springframework.security.core.AuthenticationException
import org.springframework.security.oauth2.server.resource.web.BearerTokenAuthenticationEntryPoint
import org.springframework.security.oauth2.server.resource.web.access.BearerTokenAccessDeniedHandler
import org.springframework.security.web.AuthenticationEntryPoint
import org.springframework.security.web.access.AccessDeniedHandler
import org.voidchat.common.web.Problem
import org.voidchat.common.web.problemOfStatus
import org.voidchat.common.web.writeProblem

/**
 * Answers a request that failed authentication on the servlet stack, as [ProblemAuthenticationEntryPoint] does on the
 * reactive one. The framework's [BearerTokenAuthenticationEntryPoint] sets the status and the RFC 6750
 * `WWW-Authenticate: Bearer` header; this adds the same problem body ([authenticationProblem]), and keeps the header
 * the reactive one sends ([withoutResourceMetadata]).
 */
class ServletProblemAuthenticationEntryPoint(
    private val delegate: AuthenticationEntryPoint = BearerTokenAuthenticationEntryPoint(),
) : AuthenticationEntryPoint {
    override fun commence(
        request: HttpServletRequest,
        response: HttpServletResponse,
        authException: AuthenticationException,
    ) {
        delegate.commence(request, WithoutResourceMetadata(response), authException)
        response.writeProblem(authenticationProblem(authException), request.requestURI)
    }
}

/**
 * The bearer challenge [challenge] without its RFC 9728 `resource_metadata` parameter. Pure.
 *
 * Spring Security 7.2's servlet entry point always adds one, pointing at `/.well-known/oauth-protected-resource` on the
 * service, which the chassis does not serve (it is outside the API's chain) and which the reactive entry point does not
 * advertise. Without it, both stacks send the same challenge: `Bearer`, or `Bearer error="invalid_token", ...`.
 */
internal fun withoutResourceMetadata(challenge: String): String = challenge.replace(RESOURCE_METADATA, "").trimEnd()

/** The parameter with the comma that joins it to its neighbour, whether it comes last or first. */
private val RESOURCE_METADATA = Regex("""\s*,\s*resource_metadata="[^"]*"|resource_metadata="[^"]*"\s*,?\s*""")

/** A response whose bearer challenges go out [withoutResourceMetadata]. */
private class WithoutResourceMetadata(
    response: HttpServletResponse,
) : HttpServletResponseWrapper(response) {
    override fun addHeader(
        name: String,
        value: String,
    ) = super.addHeader(name, challengeOf(name, value))

    override fun setHeader(
        name: String,
        value: String,
    ) = super.setHeader(name, challengeOf(name, value))

    private fun challengeOf(
        name: String,
        value: String,
    ): String = if (name.equals(HttpHeaders.WWW_AUTHENTICATE, ignoreCase = true)) withoutResourceMetadata(value) else value
}

/**
 * Answers an authenticated request a rule refused on the servlet stack, as [ProblemAccessDeniedHandler] does on the
 * reactive one. The framework's [BearerTokenAccessDeniedHandler] sets 403 and
 * `WWW-Authenticate: Bearer error="insufficient_scope"`; this adds the problem body, 403 `insufficient_scope`.
 */
class ServletProblemAccessDeniedHandler(
    private val delegate: AccessDeniedHandler = BearerTokenAccessDeniedHandler(),
) : AccessDeniedHandler {
    override fun handle(
        request: HttpServletRequest,
        response: HttpServletResponse,
        accessDeniedException: AccessDeniedException,
    ) {
        delegate.handle(request, response, accessDeniedException)
        response.writeProblem(INSUFFICIENT_SCOPE, request.requestURI)
    }
}

/**
 * Refuses every request it answers with 403 `forbidden`, whether or not it carries a token: the answer of the
 * actuator paths that are not open, where no token can help.
 */
class ForbiddenProblemHandler :
    AuthenticationEntryPoint,
    AccessDeniedHandler {
    override fun commence(
        request: HttpServletRequest,
        response: HttpServletResponse,
        authException: AuthenticationException,
    ) = response.writeProblem(FORBIDDEN, request.requestURI)

    override fun handle(
        request: HttpServletRequest,
        response: HttpServletResponse,
        accessDeniedException: AccessDeniedException,
    ) = response.writeProblem(FORBIDDEN, request.requestURI)

    private companion object {
        val FORBIDDEN: Problem = problemOfStatus(403)
    }
}
