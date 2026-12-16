package org.voidchat.common.grpc

import arrow.core.left
import arrow.core.right
import io.grpc.Metadata
import kotlinx.coroutines.reactor.mono
import org.springframework.security.core.context.ReactiveSecurityContextHolder
import org.springframework.security.oauth2.jwt.Jwt
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken
import org.voidchat.common.web.REQUEST_ID_KEY
import org.voidchat.protocol.Snowflake
import java.time.Instant
import kotlin.test.Test
import kotlin.test.assertEquals

/** The caller a call carries, without a call: its metadata both ways, and a REST handler's caller. */
class CallerRulesTest {
    @Test
    fun `a caller survives a round trip through metadata`() {
        val callers = listOf(Caller(Snowflake(4242), "req-1"), Caller(Snowflake(1), null), Caller(null, "req-2"), Caller(null, null))

        assertEquals(callers.map { it.right() }, callers.map { callerOf(it.toMetadata()) })
    }

    @Test
    fun `an acting user id that is not a positive canonical decimal is InvalidActingUser`() {
        val values = listOf("0", "abc", "-5", "007", "")

        assertEquals(
            values.map { CallerError.InvalidActingUser(it).left() },
            values.map { callerOf(metadata(ACTING_USER_ID_KEY to it)) },
        )
    }

    @Test
    fun `an unsafe request id is dropped`() {
        assertEquals(
            Caller(Snowflake(7), null).right(),
            callerOf(
                metadata(
                    ACTING_USER_ID_KEY to "7",
                    REQUEST_ID_METADATA_KEY to "a b\nc",
                ),
            ),
        )
    }

    @Test
    fun `a REST handler's caller is its token's user and its request id`() {
        val jwt =
            Jwt
                .withTokenValue("token")
                .header("alg", "RS256")
                .subject("4242")
                .issuedAt(Instant.parse("2026-01-01T00:00:00Z"))
                .expiresAt(Instant.parse("2026-01-01T00:15:00Z"))
                .build()

        val caller =
            mono { callerOfRequest() }
                .contextWrite(ReactiveSecurityContextHolder.withAuthentication(JwtAuthenticationToken(jwt)))
                .contextWrite { it.put(REQUEST_ID_KEY, "req-9") }
                .block()

        assertEquals(Caller(Snowflake(4242), "req-9"), caller)
    }

    @Test
    fun `a REST handler without a token or request id has an empty caller`() {
        assertEquals(Caller(null, null), mono { callerOfRequest() }.block())
    }

    private fun metadata(vararg entries: Pair<Metadata.Key<String>, String>): Metadata =
        Metadata().apply { entries.forEach { (key, value) -> put(key, value) } }
}
