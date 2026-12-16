package org.voidchat.common.observability

import io.micrometer.context.ContextRegistry
import jakarta.servlet.FilterChain
import jakarta.servlet.http.HttpServletRequest
import jakarta.servlet.http.HttpServletResponse
import org.slf4j.MDC
import org.springframework.core.Ordered
import org.springframework.security.core.context.ReactiveSecurityContextHolder
import org.springframework.security.core.context.SecurityContextHolder
import org.springframework.web.filter.OncePerRequestFilter
import org.springframework.web.server.ServerWebExchange
import org.springframework.web.server.WebFilter
import org.springframework.web.server.WebFilterChain
import org.voidchat.common.security.parseUserId
import org.voidchat.common.web.REQUEST_ID_KEY
import org.voidchat.common.web.requestId
import reactor.core.publisher.Mono

/** The key of the caller's user id in the logging context (MDC) and in the Reactor context of a request. */
const val USER_ID_KEY: String = "userId"

/**
 * The keys the chassis puts in the logging context (MDC) of a request, besides Micrometer Tracing's `traceId` and
 * `spanId`: the request id and the caller's user id. The structured console logs carry every MDC entry as a field.
 */
val LOG_CONTEXT_KEYS: List<String> = listOf(REQUEST_ID_KEY, USER_ID_KEY)

/**
 * The logging context of requests, once registered for context propagation ([register]). Reactive services keep a
 * request's [LOG_CONTEXT_KEYS] in its Reactor context; the registration makes Reactor, and Spring's coroutine support,
 * copy them into the MDC of whatever thread the request runs on, as it already does for the current observation.
 */
class LogContext private constructor(
    val keys: List<String>,
) {
    companion object {
        /** Registers with [registry] an accessor per key of [LOG_CONTEXT_KEYS] that maps the context key to the MDC key. */
        fun register(registry: ContextRegistry = ContextRegistry.getInstance()): LogContext {
            LOG_CONTEXT_KEYS.forEach { key ->
                registry.registerThreadLocalAccessor(key, { MDC.get(key) }, { value: String -> MDC.put(key, value) }, { MDC.remove(key) })
            }
            return LogContext(LOG_CONTEXT_KEYS)
        }
    }
}

/**
 * The user id to log for a caller authenticated as [name], the subject of its token: the subject when it is a user id,
 * null for a service, whose subject is its client id. Pure.
 */
fun logUserIdOf(name: String?): String? = parseUserId(name).getOrNull()?.value?.toString()

/**
 * Puts the caller's user id ([logUserIdOf]) in the Reactor context of a reactive request, under [USER_ID_KEY], from
 * where it reaches the MDC. It runs after Spring Security's filter chain ([LOG_CONTEXT_FILTER_ORDER]), which
 * authenticates the request; a request without a user leaves the key out.
 */
class UserLogContextWebFilter :
    WebFilter,
    Ordered {
    override fun filter(
        exchange: ServerWebExchange,
        chain: WebFilterChain,
    ): Mono<Void> =
        ReactiveSecurityContextHolder
            .getContext()
            .map { context -> logUserIdOf(context.authentication?.name).orEmpty() }
            .defaultIfEmpty("")
            .flatMap { userId ->
                if (userId.isEmpty()) chain.filter(exchange) else chain.filter(exchange).contextWrite { it.put(USER_ID_KEY, userId) }
            }

    override fun getOrder(): Int = LOG_CONTEXT_FILTER_ORDER
}

/**
 * Puts the request id and the caller's user id ([logUserIdOf]) in the MDC while a servlet request runs, and takes them
 * out afterwards. A servlet request keeps its thread, so the MDC needs no propagation. It runs after Spring Security's
 * filter chain ([LOG_CONTEXT_FILTER_ORDER]), which authenticates the request.
 */
class LogContextFilter :
    OncePerRequestFilter(),
    Ordered {
    override fun doFilterInternal(
        request: HttpServletRequest,
        response: HttpServletResponse,
        filterChain: FilterChain,
    ) {
        val entries =
            listOfNotNull(
                request.requestId()?.let { REQUEST_ID_KEY to it },
                logUserIdOf(SecurityContextHolder.getContext().authentication?.name)?.let { USER_ID_KEY to it },
            ).map { (key, value) -> MDC.putCloseable(key, value) }
        AutoCloseable { entries.forEach(MDC.MDCCloseable::close) }.use { filterChain.doFilter(request, response) }
    }

    override fun getOrder(): Int = LOG_CONTEXT_FILTER_ORDER
}

/** After Spring Security's filter chain, on both stacks (`-100`), so that the caller is known. */
const val LOG_CONTEXT_FILTER_ORDER: Int = 0
