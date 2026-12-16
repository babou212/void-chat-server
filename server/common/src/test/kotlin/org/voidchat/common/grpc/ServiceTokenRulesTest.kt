package org.voidchat.common.grpc

import arrow.core.left
import arrow.core.nonEmptyListOf
import arrow.core.right
import org.junit.jupiter.api.Test
import org.springframework.security.oauth2.core.OAuth2AuthorizationException
import org.springframework.security.oauth2.core.OAuth2Error
import org.springframework.security.oauth2.core.endpoint.DefaultMapOAuth2AccessTokenResponseConverter
import org.springframework.security.oauth2.core.endpoint.OAuth2ParameterNames
import org.springframework.security.oauth2.jose.jws.SignatureAlgorithm
import org.springframework.web.client.ResourceAccessException
import org.voidchat.common.testing.TestIssuer
import java.io.IOException
import java.time.Duration
import java.time.Instant
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertIs
import kotlin.test.assertTrue

class ServiceTokenRulesTest {
    private val receivedAt = Instant.parse("2026-06-01T12:00:00Z")

    @Test
    fun `a one-hour token renews at half-life`() {
        assertEquals(receivedAt + Duration.ofMinutes(30), renewAt(serviceTokenOf("token", receivedAt, Duration.ofHours(1))))
    }

    @Test
    fun `a short token renews no sooner than ten seconds after it arrived`() {
        assertEquals(receivedAt + Duration.ofSeconds(10), renewAt(serviceTokenOf("token", receivedAt, Duration.ofSeconds(4))))
    }

    @Test
    fun `the token's own issue time never moves its renewal`() {
        val issuer = TestIssuer.shared
        val claims =
            issuer
                .claims(
                    userId = 1,
                    scopes = listOf(INTERNAL_SCOPE),
                ).copy(subject = "svc-test", audience = listOf(INTERNAL_AUDIENCE))
        val tokens =
            listOf(
                issuer.sign(claims),
                // identity's clock an hour ahead of ours, and an hour behind
                issuer.sign(
                    claims.copy(issuedAt = claims.issuedAt + Duration.ofHours(1), expiresAt = claims.expiresAt + Duration.ofHours(1)),
                ),
                issuer.sign(
                    claims.copy(issuedAt = claims.issuedAt - Duration.ofHours(1), expiresAt = claims.expiresAt - Duration.ofHours(1)),
                ),
            )

        // As Spring reads the token endpoint's answer: expires_in, counted from when the answer arrived.
        val renewals = tokens.map { renewAt(serviceTokenOf(tokenResponse(it, expiresIn = 3600).accessToken, receivedAt)) }

        assertEquals(List(tokens.size) { receivedAt + Duration.ofMinutes(30) }, renewals)
    }

    @Test
    fun `failed renewals are retried after 1, 2, 4 seconds and so on, up to 30`() {
        assertEquals(listOf(1L, 2, 4, 8, 16, 30, 30).map(Duration::ofSeconds), (1..7).map { retryDelay(it) })
    }

    @Test
    fun `a token is usable until it expires`() {
        val token = serviceTokenOf("token", receivedAt, Duration.ofHours(1))

        assertFalse(usable(null, receivedAt))
        assertTrue(usable(token, receivedAt))
        assertTrue(usable(token, token.expiresAt - Duration.ofMillis(1)))
        assertFalse(usable(token, token.expiresAt))
    }

    @Test
    fun `the renewer asks at once without a token, at renewal time with one, and after the retry delay when failing`() {
        val token = serviceTokenOf("token", receivedAt, Duration.ofHours(1))
        val renewal = TokenRenewal()

        assertEquals(Duration.ZERO, nextAttemptIn(token = null, now = receivedAt, consecutiveFailures = 0, renewal = renewal))
        assertEquals(Duration.ofMinutes(20), nextAttemptIn(token, receivedAt + Duration.ofMinutes(10), 0, renewal))
        assertEquals(Duration.ZERO, nextAttemptIn(token, receivedAt + Duration.ofMinutes(40), 0, renewal))
        assertEquals(Duration.ofSeconds(4), nextAttemptIn(token, receivedAt + Duration.ofMinutes(40), 3, renewal))
    }

    @Test
    fun `a token request's failure is a refusal, an unreachable identity, or unexpected`() {
        val unreadable = OAuth2AuthorizationException(OAuth2Error("invalid_token_response"))
        val io = OAuth2AuthorizationException(OAuth2Error("invalid_token_response"), IOException("connection refused"))

        assertEquals(
            ServiceTokenFailure.Refused("invalid_client"),
            tokenFailureOf(OAuth2AuthorizationException(OAuth2Error("invalid_client"))),
        )
        assertIs<ServiceTokenFailure.Unreachable>(tokenFailureOf(unreadable))
        assertIs<ServiceTokenFailure.Unreachable>(tokenFailureOf(io))
        assertIs<ServiceTokenFailure.Unreachable>(tokenFailureOf(ResourceAccessException("timed out")))
        assertEquals(
            ServiceTokenFailure.Unexpected("java.lang.IllegalStateException: a bug"),
            tokenFailureOf(IllegalStateException("a bug")),
        )
        assertEquals("error", ServiceTokenFailure.Unexpected("x").outcome)
    }

    @Test
    fun `JWS algorithm names parse, and every unknown one is reported`() {
        assertEquals(listOf(SignatureAlgorithm.RS256, SignatureAlgorithm.ES256).right(), signatureAlgorithms(listOf("RS256", "ES256")))
        assertEquals(nonEmptyListOf("RS265", "none").left(), signatureAlgorithms(listOf("RS256", "RS265", "none")))
    }

    private fun tokenResponse(
        token: String,
        expiresIn: Long,
    ) = DefaultMapOAuth2AccessTokenResponseConverter().convert(
        mapOf(
            OAuth2ParameterNames.ACCESS_TOKEN to token,
            OAuth2ParameterNames.TOKEN_TYPE to "Bearer",
            OAuth2ParameterNames.EXPIRES_IN to expiresIn,
        ),
    )
}
