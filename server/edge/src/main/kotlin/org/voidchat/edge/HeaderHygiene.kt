package org.voidchat.edge

import org.springframework.cloud.gateway.filter.headers.HttpHeadersFilter
import org.springframework.core.Ordered
import org.springframework.http.HttpHeaders
import org.springframework.web.server.ServerWebExchange
import org.voidchat.common.web.REQUEST_ID_HEADER
import org.voidchat.common.web.requestId
import java.net.InetAddress

/** A header only edge's services may trust, so a client must never be able to send it through. */
const val USER_ID_HEADER: String = "X-User-Id"

/** The header RFC 7239 defines for what `X-Forwarded-*` say. */
const val FORWARDED_HEADER: String = "Forwarded"

private const val X_FORWARDED_PREFIX = "x-forwarded-"
private const val X_RATE_LIMIT_PREFIX = "x-ratelimit-"

/**
 * The headers a request carries on to its service, from the [incoming] ones. Pure. It drops `X-User-Id`, every
 * `X-Forwarded-*` and `Forwarded`, which a client could forge, then sets `X-Forwarded-For` to [client] (found by
 * [clientAddress]) and `X-Request-Id` to [requestId]. `Authorization` passes unchanged, so the service checks the
 * token again.
 */
fun upstreamHeaders(
    incoming: HttpHeaders,
    client: InetAddress,
    requestId: String,
): HttpHeaders =
    HttpHeaders().apply {
        incoming.headerSet().filterNot { (name, _) -> isForgeable(name) }.forEach { (name, values) -> addAll(name, values) }
        set(X_FORWARDED_FOR, client.hostAddress)
        set(REQUEST_ID_HEADER, requestId)
    }

/**
 * The headers of a service's answer that edge passes on, from the [upstream] ones. Pure. The service's
 * `X-Request-Id` and any `X-RateLimit-*` are dropped: edge has already set its own on the response, and would
 * otherwise send them twice.
 */
fun downstreamHeaders(upstream: HttpHeaders): HttpHeaders =
    HttpHeaders().apply {
        upstream
            .headerSet()
            .filterNot { (name, _) ->
                name.equals(REQUEST_ID_HEADER, ignoreCase = true) || name.lowercase().startsWith(X_RATE_LIMIT_PREFIX)
            }.forEach { (name, values) -> addAll(name, values) }
    }

private fun isForgeable(name: String): Boolean =
    name.equals(USER_ID_HEADER, ignoreCase = true) ||
        name.equals(FORWARDED_HEADER, ignoreCase = true) ||
        name.lowercase().startsWith(X_FORWARDED_PREFIX)

/**
 * Applies [upstreamHeaders] to every request edge routes. It is one of Spring Cloud Gateway's header filters, which
 * the routing filter applies to the request it sends, and runs after the gateway's own: with the gateway's
 * forwarded-header filters switched off, those only remove `Forwarded` and `X-Forwarded-*`, so this one decides.
 */
class UpstreamHeaderFilter(
    private val trusted: TrustedProxies,
) : HttpHeadersFilter,
    Ordered {
    override fun filter(
        input: HttpHeaders,
        exchange: ServerWebExchange,
    ): HttpHeaders = upstreamHeaders(input, exchange.clientAddress(trusted), exchange.requestId() ?: exchange.request.id)

    override fun getOrder(): Int = ORDER
}

/** Applies [downstreamHeaders] to every answer a service gives through edge. */
class DownstreamHeaderFilter :
    HttpHeadersFilter,
    Ordered {
    override fun filter(
        input: HttpHeaders,
        exchange: ServerWebExchange,
    ): HttpHeaders = downstreamHeaders(input)

    override fun supports(type: HttpHeadersFilter.Type): Boolean = type == HttpHeadersFilter.Type.RESPONSE

    override fun getOrder(): Int = ORDER
}

/** After the gateway's own header filters (0 to 1000), so edge's have the last word. */
private const val ORDER = Ordered.LOWEST_PRECEDENCE - 1000
