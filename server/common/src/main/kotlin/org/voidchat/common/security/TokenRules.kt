package org.voidchat.common.security

import org.springframework.core.convert.converter.Converter
import org.springframework.security.core.GrantedAuthority
import org.springframework.security.oauth2.core.OAuth2TokenValidator
import org.springframework.security.oauth2.jwt.Jwt
import org.springframework.security.oauth2.jwt.JwtClaimNames
import org.springframework.security.oauth2.jwt.JwtClaimValidator
import org.springframework.security.oauth2.server.resource.authentication.DelegatingJwtGrantedAuthoritiesConverter
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationConverter
import org.springframework.security.oauth2.server.resource.authentication.JwtGrantedAuthoritiesConverter
import org.springframework.security.oauth2.server.resource.authentication.ReactiveJwtAuthenticationConverterAdapter

/** The scope every route needs unless a service opens it: the scope of the REST API. */
const val API_SCOPE: String = "api"

/** The authority [API_SCOPE] becomes. */
const val API_AUTHORITY: String = "SCOPE_$API_SCOPE"

/**
 * The actuator paths open to everyone, on both web stacks: edge never routes `/actuator`, so only the cluster reaches
 * them.
 */
val OPEN_ACTUATOR_PATHS: List<String> = listOf("/actuator/health", "/actuator/health/**", "/actuator/prometheus")

/** The audience of tokens for the REST API, which every service requires unless it configures another. */
const val API_AUDIENCE: String = "voidchat-api"

/**
 * The one rule we add to the framework's token checks (signature, issuer, lifetime, audience): the subject is a user
 * id. Boot adds every `OAuth2TokenValidator<Jwt>` bean to the decoder it builds from properties.
 */
fun userIdSubjectValidator(): OAuth2TokenValidator<Jwt> = JwtClaimValidator<String>(JwtClaimNames.SUB) { parseUserId(it).isRight() }

/**
 * A token's authorities, through the framework's converters: each scope as `SCOPE_<scope>` (the `scope` claim,
 * a list or a space-separated string) and each role in the `roles` claim as `ROLE_<role>`.
 */
fun voidChatAuthoritiesConverter(): Converter<Jwt, Collection<GrantedAuthority>> =
    DelegatingJwtGrantedAuthoritiesConverter(
        JwtGrantedAuthoritiesConverter(),
        JwtGrantedAuthoritiesConverter().apply {
            setAuthoritiesClaimName(VoidChatClaims.ROLES)
            setAuthorityPrefix(ROLE_PREFIX)
        },
    )

/** Turns a verified token into the request's authentication, with [voidChatAuthoritiesConverter]'s authorities. */
fun voidChatJwtAuthenticationConverter(): ReactiveJwtAuthenticationConverterAdapter =
    ReactiveJwtAuthenticationConverterAdapter(voidChatServletJwtAuthenticationConverter())

/**
 * The same conversion for the servlet stack (identity): a verified token becomes the request's authentication, with
 * [voidChatAuthoritiesConverter]'s authorities. The reactive converter adapts this one.
 */
fun voidChatServletJwtAuthenticationConverter(): JwtAuthenticationConverter =
    JwtAuthenticationConverter().apply { setJwtGrantedAuthoritiesConverter(voidChatAuthoritiesConverter()) }

private const val ROLE_PREFIX = "ROLE_"
