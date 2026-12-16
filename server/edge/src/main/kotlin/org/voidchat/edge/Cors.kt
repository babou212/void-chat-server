package org.voidchat.edge

import org.springframework.http.HttpHeaders
import org.springframework.http.HttpMethod
import org.springframework.web.cors.CorsConfiguration
import org.springframework.web.cors.reactive.CorsConfigurationSource
import org.springframework.web.server.ServerWebExchange
import java.time.Duration

/**
 * CORS for the API host, given the origins browsers may call it from. Pure. With no origin, the default, every
 * cross-origin request and preflight is refused: the clients are native apps, and no browser page may call the API.
 * Clients may read the request id and the rate-limit headers.
 */
fun apiCorsConfiguration(allowedOrigins: List<String>): CorsConfiguration =
    CorsConfiguration().apply {
        this.allowedOrigins = allowedOrigins
        allowedMethods = API_METHODS.map(HttpMethod::name)
        allowedHeaders = listOf(CorsConfiguration.ALL)
        exposedHeaders = EXPOSED_HEADERS
        maxAge = PREFLIGHT_CACHE.seconds
    }

/**
 * CORS for edge, through Spring Security's `cors` support: [api] on the API host, and nothing on the auth host,
 * whose sign-in pages are identity's, with identity's own rules.
 */
class EdgeCorsSource(
    private val authHost: String,
    private val api: CorsConfiguration,
) : CorsConfigurationSource {
    override fun getCorsConfiguration(exchange: ServerWebExchange): CorsConfiguration? =
        api.takeIf { exchange.hostKind(authHost) == HostKind.API }
}

private val API_METHODS = listOf(HttpMethod.GET, HttpMethod.POST, HttpMethod.PUT, HttpMethod.PATCH, HttpMethod.DELETE)

private val EXPOSED_HEADERS =
    listOf(
        "X-Request-Id",
        "X-RateLimit-Limit",
        "X-RateLimit-Remaining",
        "X-RateLimit-Reset-After",
        "X-RateLimit-Bucket",
        HttpHeaders.RETRY_AFTER,
    )

private val PREFLIGHT_CACHE: Duration = Duration.ofHours(1)
