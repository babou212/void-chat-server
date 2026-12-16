package org.voidchat.edge

import io.netty.buffer.UnpooledByteBufAllocator
import org.springframework.core.io.buffer.DataBuffer
import org.springframework.core.io.buffer.NettyDataBuffer
import org.springframework.core.io.buffer.NettyDataBufferFactory
import org.springframework.http.HttpHeaders
import org.springframework.security.authentication.BadCredentialsException
import org.springframework.security.oauth2.core.OAuth2Error
import org.springframework.security.oauth2.jwt.BadJwtException
import org.springframework.security.oauth2.jwt.JwtValidationException
import org.springframework.security.oauth2.server.resource.InvalidBearerTokenException
import org.springframework.util.unit.DataSize
import org.voidchat.common.web.ProblemException
import org.voidchat.edge.ratelimit.countsAgainstAddress
import org.voidchat.edge.ratelimit.hasBearerToken
import reactor.core.publisher.Flux
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/** edge's small rules, without Spring: hosts, bearer tokens, refused tokens and body sizes. */
class EdgeRulesTest {
    @Test
    fun `the auth host is matched without case, and any other host or none is the API host`() {
        assertEquals(HostKind.AUTH, hostKindOf("Auth.Localhost", "auth.localhost"))
        assertEquals(HostKind.API, hostKindOf("api.localhost", "auth.localhost"))
        assertEquals(HostKind.API, hostKindOf(null, "auth.localhost"))
    }

    @Test
    fun `a bearer token is an Authorization header with the Bearer scheme, whatever its case`() {
        val headers = { value: String? -> HttpHeaders().apply { value?.let { set(HttpHeaders.AUTHORIZATION, it) } } }

        assertTrue(hasBearerToken(headers("bearer x")))
        assertTrue(hasBearerToken(headers("Bearer x")))
        assertFalse(hasBearerToken(headers("Basic x")))
        assertFalse(hasBearerToken(headers(null)))
    }

    @Test
    fun `a token that fails before its claims are checked counts against its address, one with stale claims does not`() {
        val invalidToken = OAuth2Error("invalid_token")

        assertTrue(countsAgainstAddress(InvalidBearerTokenException("Malformed token", BadJwtException("Malformed token"))))
        assertTrue(countsAgainstAddress(InvalidBearerTokenException("Bad signature", BadJwtException("Signed JWT rejected"))))
        assertFalse(
            countsAgainstAddress(
                InvalidBearerTokenException("Expired", JwtValidationException("Jwt expired", listOf(invalidToken))),
            ),
        )
        // No token at all, or a failure that is not about a bearer token, never counts.
        assertFalse(countsAgainstAddress(BadCredentialsException("no token")))
    }

    @Test
    fun `a declared length counts when it is over the limit, not at it, and no length declares nothing`() {
        val limit = DataSize.ofBytes(10)

        assertFalse(declaresTooMuch(-1, limit))
        assertFalse(declaresTooMuch(10, limit))
        assertTrue(declaresTooMuch(11, limit))
    }

    @Test
    fun `a streamed body under the limit passes whole, and each subscription counts on its own`() {
        val body = limitBody(Flux.just(bytes(4), bytes(6)), maxBytes = 10) { IllegalStateException("too large") }

        assertEquals(listOf(4, 6), body.map { it.readableByteCount() }.collectList().block())
        assertEquals(listOf(4, 6), body.map { it.readableByteCount() }.collectList().block())
    }

    @Test
    fun `a streamed body over the limit fails there, and the buffer that went over is released`() {
        val over = bytes(6)
        val body = limitBody(Flux.just(bytes(5), over), maxBytes = 10) { payloadTooLarge(DataSize.ofBytes(10)) }

        val failure = assertFailsWith<ProblemException> { body.collectList().block() }

        assertEquals(EdgeErrorCodes.PAYLOAD_TOO_LARGE, failure.code)
        assertEquals(0, (over as NettyDataBuffer).nativeBuffer.refCnt())
    }

    private fun bytes(count: Int): DataBuffer = buffers.wrap(ByteArray(count))

    private companion object {
        val buffers = NettyDataBufferFactory(UnpooledByteBufAllocator.DEFAULT)
    }
}
