package org.voidchat.common.security

import jakarta.servlet.DispatcherType
import org.springframework.beans.factory.ObjectProvider
import org.springframework.boot.autoconfigure.AutoConfiguration
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean
import org.springframework.boot.autoconfigure.condition.ConditionalOnWebApplication
import org.springframework.boot.security.autoconfigure.UserDetailsServiceAutoConfiguration
import org.springframework.boot.security.autoconfigure.actuate.web.servlet.ManagementWebSecurityAutoConfiguration
import org.springframework.boot.security.autoconfigure.web.servlet.ServletWebSecurityAutoConfiguration
import org.springframework.boot.security.oauth2.server.resource.autoconfigure.OAuth2ResourceServerAutoConfiguration
import org.springframework.boot.security.oauth2.server.resource.autoconfigure.web.OAuth2ResourceServerWebSecurityAutoConfiguration
import org.springframework.context.annotation.Bean
import org.springframework.core.Ordered
import org.springframework.core.annotation.Order
import org.springframework.security.config.annotation.web.builders.HttpSecurity
import org.springframework.security.config.http.SessionCreationPolicy
import org.springframework.security.oauth2.jwt.JwtDecoder
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationConverter
import org.springframework.security.web.SecurityFilterChain
import org.springframework.security.web.util.matcher.RequestMatcher

/**
 * The security half of the REST chassis for servlet services (identity, VOID-103), the twin of
 * [ReactiveResourceServerAutoConfiguration]: the same token checks (Boot builds the `JwtDecoder` from the same
 * properties, with the same validators), the same rules and the same problem bodies. Three chains:
 *
 * - the actuator's ([ACTUATOR_PATHS]) at order [ACTUATOR_ORDER]: [OPEN_ACTUATOR_PATHS] are open to everyone, and the
 *   rest is refused with 403 `forbidden`;
 * - the API's ([API_PATHS]) at order [API_ORDER]: stateless, bearer tokens only, no CSRF, form or basic login. Scopes
 *   become `SCOPE_…` authorities and roles `ROLE_…` ones. Every route needs the scope `api` unless the service opens
 *   it;
 * - every other path, last ([DEFAULT_ORDER]): the API's rules, so a route added outside `/api` is closed as it is on
 *   the reactive stack, whose one chain covers every path. Only the container's error dispatches pass, so that its
 *   errors render as problems.
 *
 * A service opens a route to everyone with a [PublicRoutes] bean next to its routes, never with `permitAll()` in a
 * `Customizer`: on its public routes the API's chain and the last one permit everyone and do not read the bearer token
 * at all ([ServletTokenOutsideOpenRoutes]), so an expired token, which apps send everywhere, cannot turn a public route
 * into a 401.
 *
 * A service opens a route to another scope with a `Customizer<HttpSecurity>` bean next to its routes, such as
 * `Customizer { it.authorizeHttpRequests { r -> r.requestMatchers("/api/v1/x").hasAuthority("SCOPE_y") } }`. Spring
 * Security 7.2 applies those beans, in `@Order`, to every `HttpSecurity` it hands out, so their rules come first in
 * each chain, and the API's chain closes with the public routes and `anyRequest().hasAuthority("SCOPE_api")`; they are
 * not applied a second time here. Their rules should name paths: they reach every chain of the service.
 *
 * Orders 1 to 9 and from 11 up to the last are free for a service's own chains, such as identity's authorization
 * server; each needs a `securityMatcher`, since the last chain takes every other request. The chains exist only when a
 * `JwtDecoder` bean does, as Boot's own does, so a service without the jwt properties falls back to Boot's default
 * security instead of leaving the API open. A service replaces any of them by declaring a bean with its name
 * ([ACTUATOR_CHAIN], [API_CHAIN], [DEFAULT_CHAIN]): identity, whose login chain takes every path the others leave,
 * replaces the last one.
 */
@AutoConfiguration(
    after = [OAuth2ResourceServerAutoConfiguration::class],
    before = [
        OAuth2ResourceServerWebSecurityAutoConfiguration::class,
        ManagementWebSecurityAutoConfiguration::class,
        ServletWebSecurityAutoConfiguration::class,
        UserDetailsServiceAutoConfiguration::class,
    ],
    // A service that calls others over gRPC has an OAuth2 client registration, and Boot's client auto-configuration then
    // declares a login chain for any request unless a chain exists already: these must be declared first.
    beforeName = ["org.springframework.boot.security.oauth2.client.autoconfigure.servlet.OAuth2ClientWebSecurityAutoConfiguration"],
)
@ConditionalOnWebApplication(type = ConditionalOnWebApplication.Type.SERVLET)
@ConditionalOnClass(
    name = ["org.springframework.security.config.annotation.web.builders.HttpSecurity", "jakarta.servlet.Filter"],
)
class ServletResourceServerAutoConfiguration {
    /** Scopes become `SCOPE_…` authorities and roles `ROLE_…` ones. */
    @Bean
    @ConditionalOnMissingBean
    fun servletJwtAuthenticationConverter(): JwtAuthenticationConverter = voidChatServletJwtAuthenticationConverter()

    /** 401 as a problem, with the framework's `WWW-Authenticate` header. */
    @Bean
    @ConditionalOnMissingBean
    fun servletProblemAuthenticationEntryPoint(): ServletProblemAuthenticationEntryPoint = ServletProblemAuthenticationEntryPoint()

    /** 403 as a problem, with the framework's `WWW-Authenticate` header. */
    @Bean
    @ConditionalOnMissingBean
    fun servletProblemAccessDeniedHandler(): ServletProblemAccessDeniedHandler = ServletProblemAccessDeniedHandler()

    /** The actuator's chain: health and metrics open to the cluster, everything else refused. */
    @Bean(ACTUATOR_CHAIN)
    @Order(ACTUATOR_ORDER)
    @ConditionalOnBean(JwtDecoder::class)
    @ConditionalOnMissingBean(name = [ACTUATOR_CHAIN])
    fun voidChatActuatorSecurityFilterChain(http: HttpSecurity): SecurityFilterChain {
        val forbidden = ForbiddenProblemHandler()
        return http
            .securityMatcher(ACTUATOR_PATHS)
            .stateless()
            .exceptionHandling { it.authenticationEntryPoint(forbidden).accessDeniedHandler(forbidden) }
            .authorizeHttpRequests { requests ->
                requests
                    .requestMatchers(*OPEN_ACTUATOR_PATHS.toTypedArray())
                    .permitAll()
                    .anyRequest()
                    .denyAll()
            }.build()
    }

    /** The API's chain: stateless, bearer tokens only, closed by default. */
    @Bean(API_CHAIN)
    @Order(API_ORDER)
    @ConditionalOnBean(JwtDecoder::class)
    @ConditionalOnMissingBean(name = [API_CHAIN])
    fun voidChatApiSecurityFilterChain(
        http: HttpSecurity,
        authenticationConverter: JwtAuthenticationConverter,
        entryPoint: ServletProblemAuthenticationEntryPoint,
        accessDeniedHandler: ServletProblemAccessDeniedHandler,
        publicRoutes: ObjectProvider<PublicRoutes>,
    ): SecurityFilterChain {
        val public = publicRoutesRequestMatcher(publicRoutesOf(publicRoutes.orderedStream().toList()))
        return http
            .securityMatcher(API_PATHS)
            .bearerOnly(authenticationConverter, entryPoint, accessDeniedHandler, public)
            .authorizeHttpRequests { requests ->
                requests
                    .requestMatchers(public)
                    .permitAll()
                    .anyRequest()
                    .hasAuthority(API_AUTHORITY)
            }.build()
    }

    /** Every other path, last: the API's rules, with the container's error dispatches let through. */
    @Bean(DEFAULT_CHAIN)
    @Order(DEFAULT_ORDER)
    @ConditionalOnBean(JwtDecoder::class)
    @ConditionalOnMissingBean(name = [DEFAULT_CHAIN])
    fun voidChatDefaultSecurityFilterChain(
        http: HttpSecurity,
        authenticationConverter: JwtAuthenticationConverter,
        entryPoint: ServletProblemAuthenticationEntryPoint,
        accessDeniedHandler: ServletProblemAccessDeniedHandler,
        publicRoutes: ObjectProvider<PublicRoutes>,
    ): SecurityFilterChain {
        val public = publicRoutesRequestMatcher(publicRoutesOf(publicRoutes.orderedStream().toList()))
        return http
            .bearerOnly(authenticationConverter, entryPoint, accessDeniedHandler, public)
            .authorizeHttpRequests { requests ->
                requests
                    .dispatcherTypeMatchers(DispatcherType.ERROR)
                    .permitAll()
                    .requestMatchers(public)
                    .permitAll()
                    .anyRequest()
                    .hasAuthority(API_AUTHORITY)
            }.build()
    }

    companion object {
        /** The order of the actuator's chain, the first. */
        const val ACTUATOR_ORDER = 0

        /** The order of the API's chain. Orders 1 to 9 and from 11 up are free for a service's own chains. */
        const val API_ORDER = 10

        /** The order of the chain for every other path: the last. */
        const val DEFAULT_ORDER = Ordered.LOWEST_PRECEDENCE

        /** The name of the actuator's chain, which a service declares to replace it. */
        const val ACTUATOR_CHAIN = "voidChatActuatorSecurityFilterChain"

        /** The name of the API's chain, which a service declares to replace it. */
        const val API_CHAIN = "voidChatApiSecurityFilterChain"

        /** The name of the chain for every other path, which a service declares to replace it. */
        const val DEFAULT_CHAIN = "voidChatDefaultSecurityFilterChain"

        /** The paths of the actuator's chain. */
        const val ACTUATOR_PATHS = "/actuator/**"

        /** The paths of the API's chain: every REST route. */
        const val API_PATHS = "/api/**"
    }
}

/**
 * [stateless], authenticated by a bearer token only, read on every request but the [public] ones, answering failures
 * with the chassis's problems.
 */
private fun HttpSecurity.bearerOnly(
    authenticationConverter: JwtAuthenticationConverter,
    entryPoint: ServletProblemAuthenticationEntryPoint,
    accessDeniedHandler: ServletProblemAccessDeniedHandler,
    public: RequestMatcher,
): HttpSecurity =
    stateless()
        .exceptionHandling { it.authenticationEntryPoint(entryPoint).accessDeniedHandler(accessDeniedHandler) }
        .oauth2ResourceServer { resourceServer ->
            resourceServer
                .authenticationConverter(ServletTokenOutsideOpenRoutes(public))
                .jwt { it.jwtAuthenticationConverter(authenticationConverter) }
                .authenticationEntryPoint(entryPoint)
                .accessDeniedHandler(accessDeniedHandler)
        }

/** No session, no saved requests, no CSRF tokens, no form, basic or logout endpoints: every request stands alone. */
private fun HttpSecurity.stateless(): HttpSecurity =
    sessionManagement { it.sessionCreationPolicy(SessionCreationPolicy.STATELESS) }
        .requestCache { it.disable() }
        .csrf { it.disable() }
        .httpBasic { it.disable() }
        .formLogin { it.disable() }
        .logout { it.disable() }
