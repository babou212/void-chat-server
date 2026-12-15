package org.voidchat.common.security

import org.springframework.security.authentication.AuthenticationCredentialsNotFoundException
import org.springframework.security.oauth2.core.OAuth2AuthenticationException
import org.springframework.security.oauth2.jwt.Jwt
import org.springframework.security.oauth2.server.resource.BearerTokenErrors
import org.springframework.security.oauth2.server.resource.InvalidBearerTokenException
import org.voidchat.common.web.CommonErrorCodes
import java.time.Instant
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class TokenRulesTest {
    @Test
    fun `the subject validator accepts a user id and refuses anything else`() {
        val validator = userIdSubjectValidator()

        assertFalse(validator.validate(jwt(subject = "42")).hasErrors())
        listOf("alice", "0", "-1").forEach { assertTrue(validator.validate(jwt(subject = it)).hasErrors(), it) }
        assertTrue(validator.validate(jwt(subject = null)).hasErrors())
    }

    @Test
    fun `scopes become SCOPE authorities and roles ROLE authorities`() {
        val token = jwt(subject = "42", claims = mapOf("scope" to listOf("api", "elevated"), "roles" to listOf("staff")))

        assertEquals(
            setOf("SCOPE_api", "SCOPE_elevated", "ROLE_staff"),
            voidChatAuthoritiesConverter()
                .convert(token)
                .orEmpty()
                .map { it.authority }
                .toSet(),
        )
    }

    @Test
    fun `authentication failures map to stable codes`() {
        assertEquals(CommonErrorCodes.UNAUTHENTICATED, authenticationProblem(AuthenticationCredentialsNotFoundException("none")).code)
        assertEquals(CommonErrorCodes.INVALID_TOKEN, authenticationProblem(InvalidBearerTokenException("expired")).code)
        assertEquals(
            CommonErrorCodes.INVALID_REQUEST to 400,
            authenticationProblem(
                OAuth2AuthenticationException(BearerTokenErrors.invalidRequest("two tokens")),
            ).let { it.code to it.status },
        )
    }

    private fun jwt(
        subject: String?,
        claims: Map<String, Any> = emptyMap(),
    ): Jwt =
        Jwt
            .withTokenValue("token")
            .header("alg", "RS256")
            .claim("iat", Instant.EPOCH)
            .claims { it.putAll(claims) }
            .apply { if (subject != null) subject(subject) }
            .build()
}
