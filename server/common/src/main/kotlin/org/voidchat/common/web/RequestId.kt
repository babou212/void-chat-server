package org.voidchat.common.web

import org.springframework.core.Ordered
import org.springframework.web.server.ServerWebExchange
import org.springframework.web.server.WebFilter
import org.springframework.web.server.WebFilterChain
import reactor.core.publisher.Mono
import java.util.UUID

/** The header a request id arrives in and is returned in. */
const val REQUEST_ID_HEADER: String = "X-Request-Id"

/** The key of the request id, in the exchange's attributes and in the Reactor context of the request. */
const val REQUEST_ID_KEY: String = "requestId"

private const val MAX_REQUEST_ID_LENGTH = 128

private val SAFE_REQUEST_ID = Regex("[A-Za-z0-9._-]{1,$MAX_REQUEST_ID_LENGTH}")

/** True when [value] can be used as a request id as it is: 1 to 128 characters of letters, digits, `.`, `_` and `-`. */
fun isSafeRequestId(value: String): Boolean = SAFE_REQUEST_ID.matches(value)

/** The request id for a request whose `X-Request-Id` header is [header]: the header when it is safe, otherwise a new one. */
fun requestIdFor(
    header: String?,
    newId: () -> String,
): String = header?.takeIf(::isSafeRequestId) ?: newId()

/** The id [RequestIdWebFilter] gave this request, or null outside of it. */
fun ServerWebExchange.requestId(): String? = getAttribute(REQUEST_ID_KEY)

/**
 * Gives every request an id: the caller's `X-Request-Id` when it is safe ([isSafeRequestId]), otherwise a random
 * UUID. The id is returned in the response's `X-Request-Id`, stored in the exchange's attributes and put in the
 * Reactor context under [REQUEST_ID_KEY], so error handling and logs can name the request. It runs first, so even a
 * request refused by security gets its id.
 */
class RequestIdWebFilter(
    private val newId: () -> String = { UUID.randomUUID().toString() },
) : WebFilter,
    Ordered {
    override fun filter(
        exchange: ServerWebExchange,
        chain: WebFilterChain,
    ): Mono<Void> {
        val id = requestIdFor(exchange.request.headers.getFirst(REQUEST_ID_HEADER), newId)
        exchange.response.headers.set(REQUEST_ID_HEADER, id)
        exchange.attributes[REQUEST_ID_KEY] = id
        return chain.filter(exchange).contextWrite { it.put(REQUEST_ID_KEY, id) }
    }

    override fun getOrder(): Int = Ordered.HIGHEST_PRECEDENCE
}
