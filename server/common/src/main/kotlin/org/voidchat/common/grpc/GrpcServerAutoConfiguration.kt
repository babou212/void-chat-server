package org.voidchat.common.grpc

import arrow.core.getOrElse
import org.springframework.beans.factory.ObjectProvider
import org.springframework.boot.autoconfigure.AutoConfiguration
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean
import org.springframework.boot.autoconfigure.condition.ConditionalOnBooleanProperty
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean
import org.springframework.boot.context.properties.EnableConfigurationProperties
import org.springframework.boot.security.oauth2.server.resource.autoconfigure.OAuth2ResourceServerProperties
import org.springframework.context.annotation.Bean
import org.springframework.grpc.server.GlobalServerInterceptor
import org.springframework.grpc.server.security.AuthenticationProcessInterceptor
import org.springframework.grpc.server.security.CoroutineSecurityContextInterceptor
import org.springframework.grpc.server.security.GrpcSecurity
import org.springframework.grpc.server.security.RequestMapperConfigurer
import org.springframework.security.authorization.AuthorityAuthorizationManager
import org.springframework.security.authorization.AuthorizationManager
import org.springframework.security.authorization.AuthorizationManagers
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationConverter

/**
 * Rules a service adds for single gRPC methods, next to its services, such as
 * `GrpcMethodRules { it.methods("voidchat.guild.v1.GuildService/DeleteGuild").access(internalAnd("guild.admin")) }`.
 * The chassis applies every such bean, in `@Order`, before its closing rule that every method needs
 * [INTERNAL_AUTHORITY]; the first rule that matches a method decides, so a per-method rule must demand
 * [INTERNAL_AUTHORITY] itself, which [internalAnd] does.
 */
fun interface GrpcMethodRules {
    fun configure(requests: RequestMapperConfigurer)
}

/**
 * Admits a call whose token has the scope `internal` and every one of [scopes]. Generic so it fits both
 * `AuthorizedCall.access` (which takes an `AuthorizationManager<Object>`) and an `AuthorizationManager<CallContext>`.
 */
fun <T : Any> internalAnd(vararg scopes: String): AuthorizationManager<T> =
    AuthorizationManagers.allOf(
        AuthorityAuthorizationManager.hasAuthority(INTERNAL_AUTHORITY),
        *scopes.map { AuthorityAuthorizationManager.hasAuthority<T>("SCOPE_$it") }.toTypedArray(),
    )

/**
 * The server half of the gRPC chassis. Every gRPC server is an OAuth2 resource server that accepts only service
 * tokens, and every method needs the scope `internal`:
 *
 * - an [AuthenticationProcessInterceptor] built from Spring gRPC's [GrpcSecurity], checking bearer tokens with
 *   [InternalTokenVerifier] and turning scopes into `SCOPE_…` authorities. It is declared before Boot's
 *   `GrpcServerOAuth2ResourceServerAutoConfiguration`, which backs off when one exists: Boot's would check tokens with
 *   the REST decoder (when there is a `JwtDecoder` bean), which refuses service tokens for their audience and subject;
 * - Spring gRPC's [CoroutineSecurityContextInterceptor], so coroutine handlers see the authentication (Boot declares
 *   it too, and then this one backs off);
 * - [CallerServerInterceptor], so handlers can read the [Caller] with [currentCaller].
 *
 * Security failures are the framework's: UNAUTHENTICATED without a valid token, PERMISSION_DENIED without the scope.
 *
 * Tokens are checked against `spring.security.oauth2.resourceserver.jwt.jwk-set-uri` and `issuer-uri`, the
 * settings of the REST chassis, so a service configures its issuer once.
 */
@AutoConfiguration(
    afterName = ["org.springframework.boot.grpc.server.autoconfigure.security.GrpcServerSecurityAutoConfiguration"],
    beforeName = ["org.springframework.boot.grpc.server.autoconfigure.security.GrpcServerOAuth2ResourceServerAutoConfiguration"],
)
@ConditionalOnClass(
    name = [
        "org.springframework.grpc.server.security.GrpcSecurity",
        "io.grpc.kotlin.CoroutineContextServerInterceptor",
        "org.springframework.security.oauth2.jwt.NimbusJwtDecoder",
    ],
)
@ConditionalOnBooleanProperty(name = ["spring.grpc.server.enabled"], matchIfMissing = true)
@EnableConfigurationProperties(OAuth2ResourceServerProperties::class)
class GrpcServerAutoConfiguration {
    /** Checks service tokens; a gRPC server cannot start without the key set to check them with. */
    @Bean
    @ConditionalOnBean(GrpcSecurity::class)
    @ConditionalOnMissingBean
    fun internalTokenVerifier(properties: OAuth2ResourceServerProperties): InternalTokenVerifier {
        val jwt = properties.jwt
        val jwkSetUri =
            checkNotNull(jwt.jwkSetUri) {
                "A gRPC server checks service tokens with identity's key set: set spring.security.oauth2.resourceserver.jwt.jwk-set-uri"
            }
        val algorithms =
            signatureAlgorithms(jwt.jwsAlgorithms).getOrElse { unknown ->
                error("Unknown JWS algorithms in spring.security.oauth2.resourceserver.jwt.jws-algorithms: ${unknown.joinToString()}")
            }
        return InternalTokenVerifier(internalTokenDecoder(jwkSetUri, jwt.issuerUri, algorithms))
    }

    /** Every method needs a service token with the scope `internal`, and whatever the service's [GrpcMethodRules] add. */
    @Bean
    @GlobalServerInterceptor
    @ConditionalOnBean(GrpcSecurity::class)
    @ConditionalOnMissingBean(AuthenticationProcessInterceptor::class)
    fun internalAuthenticationProcessInterceptor(
        grpcSecurity: GrpcSecurity,
        verifier: InternalTokenVerifier,
        rules: ObjectProvider<GrpcMethodRules>,
    ): AuthenticationProcessInterceptor =
        grpcSecurity
            .oauth2ResourceServer { resourceServer ->
                resourceServer.jwt { jwt -> jwt.decoder(verifier.decoder).jwtAuthenticationConverter(JwtAuthenticationConverter()) }
            }.authorizeRequests { requests ->
                rules.orderedStream().forEach { it.configure(requests) }
                requests.allRequests().hasAuthority(INTERNAL_AUTHORITY)
            }.build()

    /** Carries the security context into coroutine handlers. */
    @Bean
    @GlobalServerInterceptor
    @ConditionalOnMissingBean
    fun coroutineSecurityContextInterceptor(): CoroutineSecurityContextInterceptor = CoroutineSecurityContextInterceptor()

    /** Reads the [Caller] of every call. */
    @Bean
    @GlobalServerInterceptor
    @ConditionalOnMissingBean
    fun callerServerInterceptor(): CallerServerInterceptor = CallerServerInterceptor()
}
