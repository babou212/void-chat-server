package org.voidchat.common.grpc

import arrow.core.EitherNel
import arrow.core.mapOrAccumulate
import arrow.core.raise.ensureNotNull
import org.springframework.security.oauth2.core.OAuth2TokenValidator
import org.springframework.security.oauth2.jose.jws.SignatureAlgorithm
import org.springframework.security.oauth2.jwt.Jwt
import org.springframework.security.oauth2.jwt.JwtAudienceValidator
import org.springframework.security.oauth2.jwt.JwtDecoder
import org.springframework.security.oauth2.jwt.JwtIssuerValidator
import org.springframework.security.oauth2.jwt.JwtValidators
import org.springframework.security.oauth2.jwt.NimbusJwtDecoder

/** The audience of service tokens: identity issues them to services, for gRPC calls between services only. */
const val INTERNAL_AUDIENCE: String = "voidchat-internal"

/** The scope every gRPC method needs. */
const val INTERNAL_SCOPE: String = "internal"

/** The authority [INTERNAL_SCOPE] becomes. */
const val INTERNAL_AUTHORITY: String = "SCOPE_$INTERNAL_SCOPE"

/**
 * Checks the service tokens a gRPC server accepts. Deliberately not a `JwtDecoder` bean: one would make Boot's
 * REST decoder back off in a servlet service (identity), and it carries none of the REST validators, since a service
 * token's subject is its client id (`svc-<service>`), not a user id.
 *
 * [decoder] verifies with the same key set and issuer as the REST decoder, and requires the audience
 * [INTERNAL_AUDIENCE]; see [internalTokenDecoder].
 */
class InternalTokenVerifier(
    val decoder: JwtDecoder,
)

/**
 * The checks of a service token, all the framework's: its lifetime (with a minute of clock skew), its issuer when
 * [issuer] is set, and the audience [INTERNAL_AUDIENCE]. Pure.
 */
fun internalTokenValidator(issuer: String?): OAuth2TokenValidator<Jwt> =
    JwtValidators.createDefaultWithValidators(listOfNotNull(issuer?.let(::JwtIssuerValidator), JwtAudienceValidator(INTERNAL_AUDIENCE)))

/**
 * The JWS algorithms [names] stand for, or every name that stands for none, so a typo fails startup rather than
 * leaving the decoder with other algorithms than the ones configured. Pure.
 */
fun signatureAlgorithms(names: List<String>): EitherNel<String, List<SignatureAlgorithm>> =
    names.mapOrAccumulate { name -> ensureNotNull(SignatureAlgorithm.from(name)) { name } }

/**
 * A decoder of service tokens signed with a key from [jwkSetUri] with one of [algorithms] (RS256 by default, as
 * identity signs), checked by [internalTokenValidator].
 */
fun internalTokenDecoder(
    jwkSetUri: String,
    issuer: String?,
    algorithms: List<SignatureAlgorithm> = listOf(SignatureAlgorithm.RS256),
): JwtDecoder =
    NimbusJwtDecoder
        .withJwkSetUri(jwkSetUri)
        .jwsAlgorithms { it.addAll(algorithms) }
        .build()
        .apply { setJwtValidator(internalTokenValidator(issuer)) }
