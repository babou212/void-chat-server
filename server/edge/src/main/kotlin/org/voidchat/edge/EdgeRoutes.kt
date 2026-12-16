package org.voidchat.edge

import arrow.core.getOrElse
import org.springframework.boot.context.properties.EnableConfigurationProperties
import org.springframework.cloud.gateway.config.HttpClientCustomizer
import org.springframework.cloud.gateway.route.RouteLocator
import org.springframework.cloud.gateway.route.builder.RouteLocatorBuilder
import org.springframework.cloud.gateway.support.RouteMetadataUtils
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.web.server.ServerWebExchange

/**
 * edge's routes: first the auth host, which goes to identity whatever the path except [NOT_ON_AUTH_HOST], then the
 * route table in its order, on the API host only, each route with its response timeout. identity's API is therefore
 * reached through the API host alone, under the API host's rate limits. No route retries: Spring Cloud Gateway's Retry filter is never added, and the
 * HTTP client's own retry is off, so a request a service may already have acted on is never sent twice.
 */
@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(EdgeProperties::class)
class EdgeRoutes {
    /** The routes, once [validateRoutes] accepts the table; edge does not start on a table with problems. */
    @Bean
    fun edgeRouteLocator(
        builder: RouteLocatorBuilder,
        properties: EdgeProperties,
    ): RouteLocator {
        val routes = validateRoutes(properties.routes).getOrElse { problems -> throw IllegalStateException(describe(problems)) }
        return routeLocator(builder, properties, routes)
    }

    /**
     * Turns off Reactor Netty's retry of a request whose connection closed before the answer: it would send a POST
     * twice. A stale pooled connection then fails the request as 503 instead.
     */
    @Bean
    fun noUpstreamRetry(): HttpClientCustomizer = HttpClientCustomizer { client -> client.disableRetry(true) }

    /** Errors as problem details, with edge's own codes. */
    @Bean
    fun edgeProblemHandler(): EdgeProblemHandler = EdgeProblemHandler()

    /** The proxies whose `X-Forwarded-For` edge believes; edge does not start when one is not an address or range. */
    @Bean
    fun trustedProxies(properties: EdgeProperties): TrustedProxies =
        parseTrustedProxies(properties.trustedProxies).getOrElse { problems ->
            throw IllegalStateException("voidchat.edge.trusted-proxies: ${problems.joinToString("; ") { it.describe() }}")
        }

    /** The headers a request carries to its service. */
    @Bean
    fun upstreamHeaderFilter(trusted: TrustedProxies): UpstreamHeaderFilter = UpstreamHeaderFilter(trusted)

    /** The headers of a service's answer that edge passes on. */
    @Bean
    fun downstreamHeaderFilter(): DownstreamHeaderFilter = DownstreamHeaderFilter()

    /** The request body limit. */
    @Bean
    fun bodyLimitWebFilter(properties: EdgeProperties): BodyLimitWebFilter = BodyLimitWebFilter(properties.maxBody)

    companion object {
        /** The id of the route that sends the auth host to identity. */
        const val AUTH_HOST_ROUTE = "auth-host"

        /**
         * The paths the auth host never routes, so they are 404 `unknown_route` there: the API, which is the API
         * host's, and the actuator, which a service only shows the cluster.
         */
        val NOT_ON_AUTH_HOST: List<String> = listOf("/api/**", "/actuator/**")
    }
}

/**
 * The auth host's route, then [routes] in order, which match on the API host only. The auth host keeps its `Host`
 * header, so identity builds its sign-in pages' links for the host the browser used.
 */
fun routeLocator(
    builder: RouteLocatorBuilder,
    properties: EdgeProperties,
    routes: List<RouteSpec>,
): RouteLocator =
    routes
        .withIndex()
        .fold(
            builder.routes().route(EdgeRoutes.AUTH_HOST_ROUTE) { route ->
                route
                    .order(0)
                    .predicate { exchange -> exchange.hostKind(properties.authHost) == HostKind.AUTH }
                    .and()
                    .not { it.path(*EdgeRoutes.NOT_ON_AUTH_HOST.toTypedArray()) }
                    .filters { it.preserveHostHeader() }
                    .metadata(RouteMetadataUtils.RESPONSE_TIMEOUT_ATTR, properties.defaultTimeout.toMillis())
                    .uri(properties.authUri)
            },
        ) { table, (index, spec) ->
            table.route(spec.id) { route ->
                route
                    .order(index + 1)
                    .predicate { exchange -> exchange.hostKind(properties.authHost) == HostKind.API }
                    .and()
                    .path(*spec.paths.toTypedArray())
                    .metadata(RouteMetadataUtils.RESPONSE_TIMEOUT_ATTR, (spec.timeout ?: properties.defaultTimeout).toMillis())
                    .uri(spec.uri)
            }
        }.build()

/** Which host this request is for, from its URI's host (the `Host` header without its port). */
fun ServerWebExchange.hostKind(authHost: String): HostKind = hostKindOf(request.uri.host, authHost)
