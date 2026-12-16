package org.voidchat.common.security

import arrow.core.left
import arrow.core.right
import org.springframework.security.oauth2.jwt.Jwt
import org.voidchat.common.web.CommonErrorCodes
import org.voidchat.common.web.Problem
import org.voidchat.protocol.Snowflake
import java.time.Instant
import kotlin.test.Test
import kotlin.test.assertEquals

class PrincipalTest {
    private val everyClaim: Map<String, Any?> =
        mapOf(
            "sub" to "4242",
            "login_session" to "session-1",
            "scope" to listOf("api", "elevated"),
            "email_verified" to true,
            "mfa" to true,
            "bot" to true,
        )

    @Test
    fun `reads every claim`() {
        assertEquals(
            Principal(Snowflake(4242), "session-1", setOf("api", "elevated"), verified = true, mfa = true, bot = true).right(),
            principalOf(everyClaim),
        )
    }

    @Test
    fun `reads a verified token`() {
        val jwt =
            Jwt
                .withTokenValue("token")
                .header("alg", "RS256")
                .subject("7")
                .claim("scope", "api")
                .issuedAt(Instant.EPOCH)
                .expiresAt(Instant.EPOCH.plusSeconds(1))
                .build()

        assertEquals(Principal(Snowflake(7), null, setOf("api"), verified = false, mfa = false, bot = false).right(), jwt.toPrincipal())
    }

    @Test
    fun `reads scopes as a space-separated string`() {
        assertEquals(setOf("api", "elevated"), principalOf(everyClaim + ("scope" to " api  elevated ")).getOrNull()?.scopes)
    }

    @Test
    fun `missing optional claims are null, empty or false`() {
        assertEquals(
            Principal(Snowflake(1), null, emptySet(), verified = false, mfa = false, bot = false).right(),
            principalOf(mapOf("sub" to "1")),
        )
    }

    @Test
    fun `a missing subject is refused`() {
        assertEquals(PrincipalError.InvalidSubject(null).left(), principalOf(everyClaim - "sub"))
    }

    @Test
    fun `a subject that is not a positive canonical number is refused`() {
        listOf("alice", "", "0", "-5", "+5", "007", "4.2", " 42", "9223372036854775808").forEach { subject ->
            assertEquals(PrincipalError.InvalidSubject(subject).left(), principalOf(everyClaim + ("sub" to subject)), subject)
        }
    }

    @Test
    fun `the largest user id is accepted`() {
        assertEquals(Snowflake(Long.MAX_VALUE).right(), parseUserId(Long.MAX_VALUE.toString()))
    }

    @Test
    fun `a flag that is not a boolean is malformed`() {
        listOf("email_verified", "mfa", "bot").forEach { claim ->
            assertEquals(PrincipalError.MalformedClaim(claim).left(), principalOf(everyClaim + (claim to "yes")), claim)
        }
    }

    @Test
    fun `a login session that is not a string is malformed`() {
        assertEquals(PrincipalError.MalformedClaim("login_session").left(), principalOf(everyClaim + ("login_session" to 12)))
    }

    @Test
    fun `scopes that are neither a string nor a list of strings are malformed`() {
        listOf(42, listOf("api", 42), mapOf("api" to true)).forEach { scope ->
            assertEquals(PrincipalError.MalformedClaim("scope").left(), principalOf(everyClaim + ("scope" to scope)), scope.toString())
        }
    }

    @Test
    fun `a malformed claim is refused as 401 invalid_token naming the claim`() {
        val problem = PrincipalError.MalformedClaim("mfa").toProblem().problem

        assertEquals(Problem(401, CommonErrorCodes.INVALID_TOKEN, "The access token's mfa claim is malformed."), problem)
        assertEquals(
            "sub",
            PrincipalError
                .InvalidSubject("x")
                .toProblem()
                .problem.detail
                .substringAfter("token's ")
                .substringBefore(" claim"),
        )
    }
}
