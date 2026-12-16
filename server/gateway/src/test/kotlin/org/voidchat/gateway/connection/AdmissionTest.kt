package org.voidchat.gateway.connection

import arrow.core.left
import arrow.core.right
import org.junit.jupiter.api.Test
import org.springframework.http.HttpHeaders
import org.springframework.http.HttpStatus
import org.voidchat.common.security.API_SCOPE
import org.voidchat.common.security.Principal
import org.voidchat.protocol.Snowflake
import kotlin.test.assertEquals

/** The rules a client meets before it gets a session: the handshake's headers, then the token's scope. */
class AdmissionTest {
    private fun principal(scopes: Set<String>) =
        Principal(userId = Snowflake(7), loginSession = null, scopes = scopes, verified = true, mfa = false, bot = false)

    @Test
    fun `a handshake without an Origin header goes ahead`() {
        val headers = HttpHeaders().apply { set(HttpHeaders.USER_AGENT, "voidchat-desktop") }

        assertEquals(Unit.right(), checkHandshake(headers))
    }

    @Test
    fun `a handshake with an Origin header is refused with 403, whatever the origin`() {
        listOf("https://example.com", "null", "").forEach { origin ->
            val headers = HttpHeaders().apply { set(HttpHeaders.ORIGIN, origin) }

            assertEquals(HandshakeRefusal.BrowserOrigin.left(), checkHandshake(headers))
        }
        assertEquals(HttpStatus.FORBIDDEN, HandshakeRefusal.BrowserOrigin.status)
    }

    @Test
    fun `a token must grant the scope api`() {
        val granted = principal(setOf(API_SCOPE, "elevated"))

        assertEquals(granted.right(), withApiScope(granted))
        assertEquals(AuthenticationFailure.MissingScope.left(), withApiScope(principal(setOf("elevated"))))
        assertEquals(AuthenticationFailure.MissingScope.left(), withApiScope(principal(emptySet())))
    }
}
