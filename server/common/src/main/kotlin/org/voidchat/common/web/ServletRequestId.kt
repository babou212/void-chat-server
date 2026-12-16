package org.voidchat.common.web

import jakarta.servlet.FilterChain
import jakarta.servlet.http.HttpServletRequest
import jakarta.servlet.http.HttpServletResponse
import org.springframework.core.Ordered
import org.springframework.web.filter.OncePerRequestFilter
import java.util.UUID

/** The id [RequestIdFilter] gave this request, or null outside of it. */
fun HttpServletRequest.requestId(): String? = getAttribute(REQUEST_ID_KEY) as? String

/**
 * Gives every request of a servlet service an id, by the same rules as the reactive [RequestIdWebFilter]
 * ([requestIdFor]): the caller's `X-Request-Id` when it is safe, otherwise a random UUID. The id is returned in the
 * response's `X-Request-Id` and stored in the request's attributes under [REQUEST_ID_KEY], so error handling and logs
 * can name the request. It is the first servlet filter, so even a request refused by security gets its id.
 */
class RequestIdFilter(
    private val newId: () -> String = { UUID.randomUUID().toString() },
) : OncePerRequestFilter(),
    Ordered {
    override fun doFilterInternal(
        request: HttpServletRequest,
        response: HttpServletResponse,
        filterChain: FilterChain,
    ) {
        val id = requestIdFor(request.getHeader(REQUEST_ID_HEADER), newId)
        response.setHeader(REQUEST_ID_HEADER, id)
        request.setAttribute(REQUEST_ID_KEY, id)
        filterChain.doFilter(request, response)
    }

    override fun getOrder(): Int = Ordered.HIGHEST_PRECEDENCE
}
