package org.voidchat.common.security

import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.http.HttpHeaders
import org.springframework.http.HttpStatus
import org.springframework.test.web.reactive.server.WebTestClient
import org.voidchat.common.chassis.ChassisWebTest
import org.voidchat.common.chassis.bodyText
import org.voidchat.common.chassis.expectProblem
import org.voidchat.common.testing.TestIssuer
import org.voidchat.common.web.CommonErrorCodes
import kotlin.test.assertEquals

class ResourceServerSecurityTest
    @Autowired
    constructor(
        private val client: WebTestClient,
    ) : ChassisWebTest() {
        private val issuer = TestIssuer.shared

        @Test
        fun `a valid token reaches the handler as the right principal`() {
            val token =
                issuer.token(
                    userId = 4242,
                    scopes = listOf("api", "elevated"),
                    extra = mapOf("login_session" to "session-1", "email_verified" to true, "mfa" to true),
                )

            val body = get("/api/v1/me", token).expectStatus().isOk.bodyText()

            assertEquals(
                """{"user_id":"4242","login_session":"session-1","scopes":["api","elevated"],"verified":true,"mfa":true,"bot":false}""",
                body,
            )
        }

        @Test
        fun `a token signed by another key gets 401 invalid_token`() = expectInvalidToken(issuer.tokenSignedByAnotherKey(userId = 1))

        @Test
        fun `a token from another issuer gets 401 invalid_token`() = expectInvalidToken(issuer.tokenFromAnotherIssuer(userId = 1))

        @Test
        fun `a token for another audience gets 401 invalid_token`() = expectInvalidToken(issuer.tokenForAnotherAudience(userId = 1))

        @Test
        fun `a token whose subject is not a user id gets 401 invalid_token`() {
            // The framework names the claim our validator refused: Boot added the validator bean to its decoder.
            get("/api/v1/me", issuer.tokenWithSubject("alice"))
                .expectHeader()
                .valueMatches(
                    HttpHeaders.WWW_AUTHENTICATE,
                    """Bearer error="invalid_token", error_description="The sub claim is not valid".*""",
                ).expectProblem(HttpStatus.UNAUTHORIZED, CommonErrorCodes.INVALID_TOKEN)
        }

        @Test
        fun `a garbage token gets 401 invalid_token`() {
            expectInvalidToken("garbage")
            expectInvalidToken("not a token at all")
        }

        @Test
        fun `a token that expired more than a minute ago gets 401 invalid_token`() = expectInvalidToken(issuer.expiredToken(userId = 1))

        @Test
        fun `a request without a token gets 401 unauthenticated with a WWW-Authenticate Bearer header`() {
            client
                .get()
                .uri("/api/v1/me")
                .exchange()
                .expectHeader()
                .valueEquals(HttpHeaders.WWW_AUTHENTICATE, "Bearer")
                .expectProblem(HttpStatus.UNAUTHORIZED, CommonErrorCodes.UNAUTHENTICATED)
        }

        @Test
        fun `a token without the scope a route needs gets 403 insufficient_scope`() {
            get("/api/v1/elevated", issuer.token(userId = 7, scopes = listOf("api")))
                .expectHeader()
                .valueMatches(HttpHeaders.WWW_AUTHENTICATE, """Bearer error="insufficient_scope".*""")
                .expectProblem(HttpStatus.FORBIDDEN, CommonErrorCodes.INSUFFICIENT_SCOPE)
        }

        @Test
        fun `a route a service opens to another scope admits a token with that scope`() {
            get("/api/v1/elevated", issuer.token(userId = 7, scopes = listOf("elevated"))).expectStatus().isOk
        }

        @Test
        fun `a route added without a security rule is refused to a caller without the scope api`() {
            get("/api/v1/plain", issuer.token(userId = 7, scopes = listOf("elevated")))
                .expectProblem(HttpStatus.FORBIDDEN, CommonErrorCodes.INSUFFICIENT_SCOPE)
            client
                .get()
                .uri("/api/v1/plain")
                .exchange()
                .expectProblem(HttpStatus.UNAUTHORIZED, CommonErrorCodes.UNAUTHENTICATED)
            get("/api/v1/plain", issuer.token(userId = 7)).expectStatus().isOk
        }

        @Test
        fun `a route a service opens to everyone needs no token`() {
            client
                .get()
                .uri("/api/v1/public")
                .exchange()
                .expectStatus()
                .isOk
        }

        @Test
        fun `actuator health stays open without a token`() {
            client
                .get()
                .uri("/actuator/health")
                .exchange()
                .expectStatus()
                .isOk
        }

        @Test
        fun `responses start no session`() {
            get("/api/v1/me", issuer.token(userId = 7))
                .expectStatus()
                .isOk
                .expectHeader()
                .doesNotExist(HttpHeaders.SET_COOKIE)
            client
                .get()
                .uri("/api/v1/me")
                .exchange()
                .expectStatus()
                .isUnauthorized
                .expectHeader()
                .doesNotExist(HttpHeaders.SET_COOKIE)
        }

        private fun get(
            path: String,
            token: String,
        ): WebTestClient.ResponseSpec =
            client
                .get()
                .uri(path)
                .headers { it.setBearerAuth(token) }
                .exchange()

        private fun expectInvalidToken(token: String) {
            get("/api/v1/me", token)
                .expectHeader()
                .valueMatches(HttpHeaders.WWW_AUTHENTICATE, """Bearer error="invalid_token".*""")
                .expectProblem(HttpStatus.UNAUTHORIZED, CommonErrorCodes.INVALID_TOKEN)
        }
    }
