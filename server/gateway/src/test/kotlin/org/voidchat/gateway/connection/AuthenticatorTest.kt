package org.voidchat.gateway.connection

import arrow.core.right
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Test
import org.springframework.security.oauth2.core.OAuth2Error
import org.springframework.security.oauth2.jwt.BadJwtException
import org.springframework.security.oauth2.jwt.Jwt
import org.springframework.security.oauth2.jwt.JwtException
import org.springframework.security.oauth2.jwt.JwtValidationException
import org.springframework.security.oauth2.jwt.ReactiveJwtDecoder
import org.voidchat.common.security.API_SCOPE
import org.voidchat.common.security.Principal
import org.voidchat.protocol.Snowflake
import reactor.core.publisher.Mono
import java.time.Instant
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertIs

/** The token check against a decoder that answers as told: a bad token is refused, a decoder that fails is an outage. */
class AuthenticatorTest {
    private fun decoding(answer: Mono<Jwt>) = Authenticator(ReactiveJwtDecoder { answer })

    private fun jwt(scope: String) =
        Jwt
            .withTokenValue("token")
            .header("alg", "RS256")
            .subject("7")
            .claim("scope", scope)
            .issuedAt(Instant.parse("2026-12-16T12:00:00Z"))
            .build()

    @Test
    fun `a token the decoder verifies, with the scope api, gives its principal`() =
        runBlocking<Unit> {
            val principal = decoding(Mono.just(jwt(API_SCOPE))).authenticate("token")

            assertEquals(
                Principal(
                    userId = Snowflake(7),
                    loginSession = null,
                    scopes = setOf(API_SCOPE),
                    verified = false,
                    mfa = false,
                    bot = false,
                ).right(),
                principal,
            )
        }

    @Test
    fun `a token the decoder refuses is rejected, which closes with 4004`() =
        runBlocking<Unit> {
            val bad = decoding(Mono.error(BadJwtException("Malformed token"))).authenticate("token")
            val expired =
                decoding(
                    Mono.error(JwtValidationException("Expired", listOf(OAuth2Error("invalid_token")))),
                ).authenticate("token")

            assertEquals(AuthenticationFailure.Rejected("BadJwtException"), bad.leftOrNull())
            assertIs<AuthenticationFailure.Rejected>(expired.leftOrNull())
        }

    @Test
    fun `a token without the scope api is refused`() =
        runBlocking<Unit> {
            assertEquals(AuthenticationFailure.MissingScope, decoding(Mono.just(jwt("elevated"))).authenticate("token").leftOrNull())
        }

    @Test
    fun `a decoder that cannot check the token, as when the key set is out of reach, throws instead of refusing it`() =
        runBlocking<Unit> {
            assertFailsWith<JwtException> { decoding(Mono.error(JwtException("Failed to validate the token"))).authenticate("token") }
            assertFailsWith<IllegalStateException> {
                decoding(
                    Mono.error(IllegalStateException("Could not obtain the keys")),
                ).authenticate("token")
            }
        }
}
