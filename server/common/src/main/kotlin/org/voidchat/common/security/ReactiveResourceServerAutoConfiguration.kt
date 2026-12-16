package org.voidchat.common.security

import org.springframework.beans.factory.ObjectProvider
import org.springframework.boot.autoconfigure.AutoConfiguration
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean
import org.springframework.boot.autoconfigure.condition.ConditionalOnWebApplication
import org.springframework.boot.security.autoconfigure.ReactiveUserDetailsServiceAutoConfiguration
import org.springframework.boot.security.autoconfigure.actuate.web.reactive.ReactiveManagementWebSecurityAutoConfiguration
import org.springframework.boot.security.autoconfigure.web.reactive.ReactiveWebSecurityAutoConfiguration
import org.springframework.boot.security.oauth2.server.resource.autoconfigure.reactive.ReactiveOAuth2ResourceServerAutoConfiguration
import org.springframework.boot.security.oauth2.server.resource.autoconfigure.web.reactive.ReactiveOAuth2ResourceServerWebSecurityAutoConfiguration
import org.springframework.context.annotation.Bean
import org.springframework.security.config.web.server.ServerHttpSecurity
import org.springframework.security.oauth2.jwt.ReactiveJwtDecoder
import org.springframework.security.oauth2.server.resource.authentication.ReactiveJwtAuthenticationConverterAdapter
import org.springframework.security.web.server.SecurityWebFilterChain
import org.springframework.security.web.server.context.NoOpServerSecurityContextRepository

/**
 * The security half of the REST chassis: every reactive service is a stateless OAuth2 resource server that takes
 * bearer tokens only, and every route needs the scope `api` unless the service opens it.
 *
 * Tokens are checked by the framework alone. Boot builds the `ReactiveJwtDecoder` from properties, and the chain
 * below is only declared when it has:
 *
 * - `spring.security.oauth2.resourceserver.jwt.jwk-set-uri`: identity's key set, by its internal address;
 * - `spring.security.oauth2.resourceserver.jwt.issuer-uri`: identity's public name. With the key-set address also
 *   set, Boot checks the issuer without calling it, so a service starts while identity is down;
 * - `spring.security.oauth2.resourceserver.jwt.audiences` = `voidchat-api`, which a service need not set: common makes it the
 *   default ([DefaultAudienceEnvironmentPostProcessor]), so a service that sets only the two above still refuses
 *   tokens for any other audience.
 *
 * Development key, until identity issues tokens (VOID-019): no key is committed. Make one with
 * `openssl genpkey -algorithm RSA -pkeyopt rsa_keygen_bits:2048 -out dev-signing.pem` and
 * `openssl pkey -in dev-signing.pem -pubout -out dev-signing.pub`, point
 * `spring.security.oauth2.resourceserver.jwt.public-key-location` at `file:dev-signing.pub` (the audience is still
 * required), and sign tokens with the private key. That property only takes effect when neither `jwk-set-uri`
 * nor `issuer-uri` is set, and then the issuer is not checked: it is for running the spine by hand only.
 *
 * A service opens a route to everyone with a [PublicRoutes] bean next to its routes, never with `permitAll()` in a
 * `Customizer`: on its public routes the chain permits everyone and does not read the bearer token at all
 * ([TokenOutsideOpenRoutes]), so an expired token, which apps send everywhere, cannot turn a public route into a 401.
 *
 * A service opens a route to another scope with a `Customizer<ServerHttpSecurity>` bean next to its routes, such as
 * `Customizer { it.authorizeExchange { r -> r.pathMatchers("/api/v1/x").hasAuthority("SCOPE_y") } }`. Spring Security
 * applies those beans, in `@Order`, to the `ServerHttpSecurity` it hands to this chain, so their rules come first and
 * the chain closes with the public routes, the open actuator paths and `anyExchange().hasAuthority("SCOPE_api")`. A
 * service that must can replace the whole chain by declaring its own `SecurityWebFilterChain`.
 */
@AutoConfiguration(
    after = [ReactiveOAuth2ResourceServerAutoConfiguration::class],
    before = [
        ReactiveOAuth2ResourceServerWebSecurityAutoConfiguration::class,
        ReactiveManagementWebSecurityAutoConfiguration::class,
        ReactiveWebSecurityAutoConfiguration::class,
        ReactiveUserDetailsServiceAutoConfiguration::class,
    ],
    // A service that calls others over gRPC has an OAuth2 client registration, and Boot's client auto-configuration
    // then declares a login chain (`springSecurityFilterChain`) unless a chain exists already: this one must be
    // declared first.
    beforeName = [
        "org.springframework.boot.security.oauth2.client.autoconfigure.reactive.ReactiveOAuth2ClientWebSecurityAutoConfiguration",
    ],
)
@ConditionalOnWebApplication(type = ConditionalOnWebApplication.Type.REACTIVE)
@ConditionalOnClass(
    name = ["org.springframework.security.config.web.server.ServerHttpSecurity", "org.springframework.web.server.WebFilter"],
)
class ReactiveResourceServerAutoConfiguration {
    /** Scopes become `SCOPE_…` authorities and roles `ROLE_…` ones. */
    @Bean
    @ConditionalOnMissingBean
    fun jwtAuthenticationConverter(): ReactiveJwtAuthenticationConverterAdapter = voidChatJwtAuthenticationConverter()

    /** 401 as a problem, with the framework's `WWW-Authenticate` header. */
    @Bean
    @ConditionalOnMissingBean
    fun problemAuthenticationEntryPoint(): ProblemAuthenticationEntryPoint = ProblemAuthenticationEntryPoint()

    /** 403 as a problem, with the framework's `WWW-Authenticate` header. */
    @Bean
    @ConditionalOnMissingBean
    fun problemAccessDeniedHandler(): ProblemAccessDeniedHandler = ProblemAccessDeniedHandler()

    /** The service's one chain: stateless, bearer tokens only, closed by default. */
    @Bean
    @ConditionalOnBean(ReactiveJwtDecoder::class)
    @ConditionalOnMissingBean(SecurityWebFilterChain::class)
    fun voidChatSecurityWebFilterChain(
        http: ServerHttpSecurity,
        authenticationConverter: ReactiveJwtAuthenticationConverterAdapter,
        entryPoint: ProblemAuthenticationEntryPoint,
        accessDeniedHandler: ProblemAccessDeniedHandler,
        publicRoutes: ObjectProvider<PublicRoutes>,
    ): SecurityWebFilterChain {
        val public = publicRoutesMatcher(publicRoutesOf(publicRoutes.orderedStream().toList()))
        return http
            .securityContextRepository(NoOpServerSecurityContextRepository.getInstance())
            .requestCache { it.disable() }
            .csrf { it.disable() }
            .httpBasic { it.disable() }
            .formLogin { it.disable() }
            .logout { it.disable() }
            .exceptionHandling { it.authenticationEntryPoint(entryPoint).accessDeniedHandler(accessDeniedHandler) }
            .oauth2ResourceServer { resourceServer ->
                resourceServer
                    .bearerTokenConverter(TokenOutsideOpenRoutes(public))
                    .jwt { it.jwtAuthenticationConverter(authenticationConverter) }
                    .authenticationEntryPoint(entryPoint)
                    .accessDeniedHandler(accessDeniedHandler)
            }.authorizeExchange { exchanges ->
                exchanges
                    .matchers(public)
                    .permitAll()
                    .pathMatchers(*OPEN_PATHS.toTypedArray())
                    .permitAll()
                    .anyExchange()
                    .hasAuthority(API_AUTHORITY)
            }.build()
    }

    companion object {
        /** Open to everyone: edge never routes `/actuator`, so only the cluster reaches them ([OPEN_ACTUATOR_PATHS]). */
        val OPEN_PATHS: List<String> = OPEN_ACTUATOR_PATHS
    }
}
