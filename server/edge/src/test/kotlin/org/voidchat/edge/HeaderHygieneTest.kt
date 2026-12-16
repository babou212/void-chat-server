package org.voidchat.edge

import org.springframework.http.HttpHeaders
import java.net.InetAddress
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/** What edge passes on to a service in the headers: [upstreamHeaders] and [downstreamHeaders], without Spring. */
class HeaderHygieneTest {
    private val client203: InetAddress = checkNotNull(parseAddress("203.0.113.7"))

    private fun incoming(vararg headers: Pair<String, String>): HttpHeaders =
        HttpHeaders().apply { headers.forEach { (name, value) -> add(name, value) } }

    @Test
    fun `a forged X-User-Id never reaches the upstream, whatever its case`() {
        val out = upstreamHeaders(incoming("X-User-Id" to "42", "x-user-id" to "43", "X-USER-ID" to "44"), client203, "req-1")

        assertTrue(out.getOrEmpty(USER_ID_HEADER).isEmpty(), out.toString())
    }

    @Test
    fun `forwarded headers are replaced by edge's own X-Forwarded-For`() {
        val out =
            upstreamHeaders(
                incoming(
                    "Forwarded" to "for=192.0.2.60;proto=http",
                    "X-Forwarded-For" to "192.0.2.60",
                    "X-Forwarded-Host" to "evil.example",
                    "X-Forwarded-Proto" to "http",
                    "X-Forwarded-Port" to "80",
                    "x-forwarded-prefix" to "/admin",
                ),
                client203,
                "req-1",
            )

        assertEquals(listOf("203.0.113.7"), out.getOrEmpty("X-Forwarded-For"))
        assertEquals(setOf("x-forwarded-for", "x-request-id"), out.headerNames().map { it.lowercase() }.toSet())
    }

    @Test
    fun `the request id is set, and Authorization and other headers pass unchanged`() {
        val out =
            upstreamHeaders(
                incoming("Authorization" to "Bearer abc.def.ghi", "X-Request-Id" to "forged", "Accept" to "application/json"),
                client203,
                "req-7",
            )

        assertEquals(listOf("req-7"), out.getOrEmpty("X-Request-Id"))
        assertEquals(listOf("Bearer abc.def.ghi"), out.getOrEmpty(HttpHeaders.AUTHORIZATION))
        assertEquals(listOf("application/json"), out.getOrEmpty(HttpHeaders.ACCEPT))
    }

    @Test
    fun `a service's own request id and limit headers are dropped from its answer, so the caller sees edge's once`() {
        val out =
            downstreamHeaders(
                incoming(
                    "X-Request-Id" to "req-7",
                    "X-RateLimit-Remaining" to "3",
                    "Content-Type" to "application/json",
                ),
            )

        assertEquals(listOf("Content-Type"), out.headerNames().toList())
    }
}
