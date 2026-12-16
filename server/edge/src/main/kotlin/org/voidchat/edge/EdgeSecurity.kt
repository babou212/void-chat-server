package org.voidchat.edge

import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.http.HttpMethod
import org.springframework.http.HttpStatus
import org.springframework.security.config.web.server.SecurityWebFiltersOrder
import org.springframework.security.config.web.server.ServerHttpSecurity
import org.springframework.security.oauth2.server.resource.authentication.ReactiveJwtAuthenticationConverterAdapter
import org.springframework.security.web.server.SecurityWebFilterChain
import org.springframework.security.web.server.context.NoOpServerSecurityContextRepository
import org.springframework.security.web.server.firewall.ServerExchangeRejectedHandler
import org.springframework.security.web.server.util.matcher.OrServerWebExchangeMatcher
import org.springframework.security.web.server.util.matcher.ServerWebExchangeMatcher
import org.voidchat.common.security.ProblemAccessDeniedHandler
import org.voidchat.common.security.ProblemAuthenticationEntryPoint
import org.voidchat.common.security.PublicRoute
import org.voidchat.common.security.ReactiveResourceServerAutoConfiguration
import org.voidchat.common.security.TokenOutsideOpenRoutes
import org.voidchat.common.security.publicRoutesMatcher
import org.voidchat.common.web.CommonErrorCodes
import org.voidchat.common.web.Problem
import org.voidchat.common.web.writeProblem
import org.voidchat.edge.ratelimit.CountingEntryPoint
import org.voidchat.edge.ratelimit.InvalidTokenWebFilter
import org.voidchat.edge.ratelimit.RateLimitTelemetry
import org.voidchat.edge.ratelimit.RateLimitWebFilter
import org.voidchat.edge.ratelimit.RateLimiter
import org.voidchat.edge.ratelimit.RateLimits

/**
 * The API routes open without a token, listed one by one: the gateway address, registration, invite previews and
 * webhook execution. Everything on the auth host is open too, because identity protects it itself. The owning
 * services declare the same routes as their [org.voidchat.common.security.PublicRoutes].
 */
val PUBLIC_ROUTES: List<PublicRoute> =
    listOf(
        PublicRoute(HttpMethod.GET, GATEWAY_ADDRESS_PATH),
        PublicRoute(HttpMethod.POST, "/api/v1/auth/register"),
        PublicRoute(HttpMethod.GET, "/api/v1/invites/*"),
        PublicRoute(HttpMethod.POST, "/api/v1/webhooks/*/*"),
    )

/**
 * edge's security: an OAuth2 resource server through the chassis's parts (its entry point, access-denied handler and
 * token converter), with edge's own rules in place of the chassis's chain:
 *
 * 1. the auth host is open;
 * 2. [PUBLIC_ROUTES] are open;
 * 3. every other API path ([API_PATHS]) needs a valid token, and nothing more: which scope a route needs is the owning
 *    service's rule, so there is one place to look;
 * 4. the chassis's open actuator paths, and anything else, pass on to routing, which answers `unknown_route`.
 *
 * On open routes the bearer token is not read at all, so an expired token, which apps send to open routes all the
 * time, cannot turn an open route into a 401. The rate limits run inside the chain: [InvalidTokenWebFilter] before
 * authentication, [RateLimitWebFilter] after authorization, and [CountingEntryPoint] counts each refused token. Spring Security's strict exchange firewall stays on: an encoded slash or
 * period, or a dot segment, is 400 before any rule or route sees the path.
 */
@Configuration(proxyBeanMethods = false)
class EdgeSecurity {
    @Bean
    fun edgeSecurityWebFilterChain(
        http: ServerHttpSecurity,
        properties: EdgeProperties,
        authenticationConverter: ReactiveJwtAuthenticationConverterAdapter,
        entryPoint: ProblemAuthenticationEntryPoint,
        accessDeniedHandler: ProblemAccessDeniedHandler,
        limiter: RateLimiter,
        rateLimits: RateLimits,
        trusted: TrustedProxies,
        telemetry: RateLimitTelemetry,
    ): SecurityWebFilterChain {
        val authHost = onAuthHost(properties.authHost)
        val publicRoutes = publicRoutesMatcher(PUBLIC_ROUTES)
        val open = OrServerWebExchangeMatcher(authHost, publicRoutes)
        val countingEntryPoint = CountingEntryPoint(entryPoint, limiter, rateLimits, trusted)
        return http
            .securityContextRepository(NoOpServerSecurityContextRepository.getInstance())
            .requestCache { it.disable() }
            .csrf { it.disable() }
            .httpBasic { it.disable() }
            .formLogin { it.disable() }
            .logout { it.disable() }
            .cors { it.configurationSource(EdgeCorsSource(properties.authHost, apiCorsConfiguration(properties.cors.allowedOrigins))) }
            .exceptionHandling { it.authenticationEntryPoint(countingEntryPoint).accessDeniedHandler(accessDeniedHandler) }
            .oauth2ResourceServer { resourceServer ->
                resourceServer
                    .bearerTokenConverter(TokenOutsideOpenRoutes(open))
                    .jwt { it.jwtAuthenticationConverter(authenticationConverter) }
                    .authenticationEntryPoint(countingEntryPoint)
                    .accessDeniedHandler(accessDeniedHandler)
            }.addFilterBefore(InvalidTokenWebFilter(limiter, rateLimits, trusted, open, telemetry), SecurityWebFiltersOrder.AUTHENTICATION)
            .addFilterAfter(
                RateLimitWebFilter(limiter, rateLimits, trusted, properties.authHost, telemetry),
                SecurityWebFiltersOrder.AUTHORIZATION,
            ).authorizeExchange { exchanges ->
                exchanges
                    .matchers(authHost)
                    .permitAll()
                    .matchers(publicRoutes)
                    .permitAll()
                    .pathMatchers(API_PATHS)
                    .authenticated()
                    .pathMatchers(*ReactiveResourceServerAutoConfiguration.OPEN_PATHS.toTypedArray())
                    .permitAll()
                    .anyExchange()
                    .permitAll()
            }.build()
    }

    /**
     * Answers a request the strict exchange firewall refused (an encoded slash or period, a dot segment, a forbidden
     * method or header) as a 400 problem, instead of the firewall's bare status.
     */
    @Bean
    fun edgeExchangeRejectedHandler(): ServerExchangeRejectedHandler =
        ServerExchangeRejectedHandler {
            exchange,
            _,
            ->
            exchange.writeProblem(REJECTED)
        }

    companion object {
        /** Every API path: they need a token unless open. */
        const val API_PATHS = "/api/**"

        private val REJECTED =
            Problem(HttpStatus.BAD_REQUEST.value(), CommonErrorCodes.BAD_REQUEST, "The request's path or headers are not allowed.")
    }
}

/** Matches requests for the auth host. */
fun onAuthHost(authHost: String): ServerWebExchangeMatcher =
    ServerWebExchangeMatcher { exchange ->
        if (exchange.hostKind(authHost) ==
            HostKind.AUTH
        ) {
            ServerWebExchangeMatcher.MatchResult.match()
        } else {
            ServerWebExchangeMatcher.MatchResult.notMatch()
        }
    }
