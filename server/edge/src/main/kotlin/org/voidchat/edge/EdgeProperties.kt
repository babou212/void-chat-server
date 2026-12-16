package org.voidchat.edge

import org.springframework.boot.context.properties.ConfigurationProperties
import org.springframework.util.unit.DataSize
import org.voidchat.edge.ratelimit.RateLimitProperties
import java.net.URI
import java.time.Duration

/**
 * Settings of edge, under `voidchat.edge`.
 *
 * @property routes the route table, matched from the top: each service ticket adds its rows, most specific first
 * ([validateRoutes] refuses a table where an earlier catch-all hides a later path).
 * @property authHost the host name of the sign-in host (`auth.<domain>`), routed to identity as a whole.
 * @property authUri identity's address, where requests for [authHost] go.
 * @property gatewayUrl the public WebSocket address `GET /api/v1/gateway` returns.
 * @property cors the origins browsers may call the API from; none unless configured.
 * @property defaultTimeout how long a service may take to answer a route without a timeout of its own.
 * @property maxBody the largest request body edge passes on; files go straight to object storage.
 * @property trustedProxies the proxies, as addresses or CIDR ranges, whose `X-Forwarded-For` edge believes.
 * @property rateLimits the rate limits, under `voidchat.edge.rate-limits`.
 */
@ConfigurationProperties("voidchat.edge")
data class EdgeProperties(
    val routes: List<RouteSpec>,
    val authHost: String,
    val authUri: URI,
    val gatewayUrl: URI,
    val cors: Cors = Cors(),
    val defaultTimeout: Duration = Duration.ofSeconds(10),
    val maxBody: DataSize = DataSize.ofMegabytes(1),
    val trustedProxies: List<String> = emptyList(),
    val rateLimits: RateLimitProperties,
) {
    init {
        require(authHost.isNotBlank()) { "voidchat.edge.auth-host must be set" }
        require(defaultTimeout.isPositive) { "voidchat.edge.default-timeout must be positive, was $defaultTimeout" }
        require(maxBody.toBytes() > 0) { "voidchat.edge.max-body must be positive, was $maxBody" }
    }

    /** CORS for the API host: [allowedOrigins] empty means no browser page may call the API. */
    data class Cors(
        val allowedOrigins: List<String> = emptyList(),
    )
}

/**
 * One row of the route table: requests whose path matches one of [paths] (Spring path patterns under `/api/v1/`) go
 * to [uri], which must answer within [timeout], or edge's default timeout when it is null.
 */
data class RouteSpec(
    val id: String,
    val paths: List<String>,
    val uri: URI,
    val timeout: Duration? = null,
)
