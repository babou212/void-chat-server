package org.voidchat.edge

import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.beans.factory.annotation.Value
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.webtestclient.autoconfigure.AutoConfigureWebTestClient
import org.springframework.http.HttpHeaders
import org.springframework.http.HttpMethod
import org.springframework.http.HttpStatus
import org.springframework.http.MediaType
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.springframework.test.web.reactive.server.WebTestClient
import org.voidchat.common.testing.TestIssuer
import org.voidchat.common.web.CommonErrorCodes
import java.net.URI
import kotlin.test.assertEquals
import kotlin.test.assertNull
import kotlin.test.assertTrue

/** What edge lets through to a service, and what it turns away before any service sees it. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@AutoConfigureWebTestClient
class EdgeSecurityTest
    @Autowired
    constructor(
        private val client: WebTestClient,
        @param:Value("\${local.server.port}") private val port: Int,
    ) {
        private fun edge(pathAndQuery: String): URI = URI("http://localhost:$port$pathAndQuery")

        private fun noStubReceived(query: String) {
            assertTrue(canary.requestsMarked(query).isEmpty(), "canary received $query")
            assertTrue(identity.requestsMarked(query).isEmpty(), "identity received $query")
        }

        @Test
        fun `a protected route without a token is 401 and the upstream is never called`() {
            val query = marker()

            client
                .post()
                .uri(edge("/api/v1/canary/pings?$query"))
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{}")
                .exchange()
                .expectProblem(HttpStatus.UNAUTHORIZED, CommonErrorCodes.UNAUTHENTICATED)

            noStubReceived(query)
        }

        @Test
        fun `a protected route with a bad token is 401 invalid_token and the upstream is never called`() {
            val query = marker()

            client
                .get()
                .uri(edge("/api/v1/canary/pings?$query"))
                .headers { it.setBearerAuth(TestIssuer.shared.tokenSignedByAnotherKey(newUserId())) }
                .exchange()
                .expectProblem(HttpStatus.UNAUTHORIZED, CommonErrorCodes.INVALID_TOKEN)

            noStubReceived(query)
        }

        @Test
        fun `a valid token reaches the upstream with its Authorization header unchanged`() {
            val query = marker()
            val token = tokenFor()

            client
                .get()
                .uri(edge("/api/v1/canary/pings?$query"))
                .headers { it.setBearerAuth(token) }
                .exchange()
                .expectStatus()
                .isOk

            assertEquals(listOf("Bearer $token"), canary.requestsMarked(query).single().header(HttpHeaders.AUTHORIZATION))
        }

        @Test
        fun `a public route passes without a token`() {
            val query = marker()

            client
                .post()
                .uri(edge("/api/v1/auth/register?$query"))
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{}")
                .exchange()
                .expectStatus()
                .isOk

            assertEquals(1, identity.requestsMarked(query).size)
        }

        @Test
        fun `an expired token on a public route and on the auth host still passes`() {
            val expired = TestIssuer.shared.expiredToken(newUserId())
            val register = marker()
            val authorize = marker()

            client
                .post()
                .uri(edge("/api/v1/auth/register?$register"))
                .headers { it.setBearerAuth(expired) }
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{}")
                .exchange()
                .expectStatus()
                .isOk
            client
                .get()
                .uri(edge("/oauth2/authorize?$authorize"))
                .header(HttpHeaders.HOST, AUTH_HOST)
                .headers { it.setBearerAuth("not-even-a-token") }
                .exchange()
                .expectStatus()
                .isOk

            // The token is not read on open routes: it reaches identity as sent, for identity to judge.
            assertEquals(listOf("Bearer $expired"), identity.requestsMarked(register).single().header(HttpHeaders.AUTHORIZATION))
            assertEquals(1, identity.requestsMarked(authorize).size)
        }

        @Test
        fun `a token without the api scope still reaches the upstream`() {
            val query = marker()

            client
                .get()
                .uri(edge("/api/v1/canary/pings?$query"))
                .headers { it.setBearerAuth(TestIssuer.shared.token(newUserId(), scopes = listOf("bot.read"))) }
                .exchange()
                .expectStatus()
                .isOk

            assertEquals(1, canary.requestsMarked(query).size)
        }

        @Test
        fun `a cross-origin preflight is refused when no origin is configured`() {
            val query = marker()

            client
                .method(HttpMethod.OPTIONS)
                .uri(edge("/api/v1/canary/pings?$query"))
                .header(HttpHeaders.ORIGIN, "https://page.example")
                .header(HttpHeaders.ACCESS_CONTROL_REQUEST_METHOD, "POST")
                .header(HttpHeaders.ACCESS_CONTROL_REQUEST_HEADERS, "authorization, content-type")
                .exchange()
                .expectStatus()
                .isForbidden
                .expectHeader()
                .doesNotExist(HttpHeaders.ACCESS_CONTROL_ALLOW_ORIGIN)

            noStubReceived(query)
        }

        @Test
        fun `a cross-origin request from a page is refused when no origin is configured`() {
            val query = marker()

            val response =
                client
                    .get()
                    .uri(edge("/api/v1/canary/pings?$query"))
                    .header(HttpHeaders.ORIGIN, "https://page.example")
                    .headers { it.setBearerAuth(tokenFor()) }
                    .exchange()
                    .expectStatus()
                    .isForbidden
                    .returnResult(String::class.java)

            assertNull(response.responseHeaders.accessControlAllowOrigin)
            noStubReceived(query)
        }

        @Test
        fun `an encoded dot-segment path is 400 and reaches no upstream`() {
            val query = marker()

            listOf(
                "/api/v1/canary/..%2Fauth/register",
                "/api/v1/canary/%2e%2e/auth/register",
                "/api/v1/canary/../auth/register",
            ).forEach { path ->
                client
                    .post()
                    .uri(edge("$path?$query"))
                    .contentType(MediaType.APPLICATION_JSON)
                    .bodyValue("{}")
                    .exchange()
                    .expectProblem(HttpStatus.BAD_REQUEST, CommonErrorCodes.BAD_REQUEST)
            }

            noStubReceived(query)
        }

        @Test
        fun `a gRPC method path is 404 unknown_route and reaches no upstream`() {
            val query = marker()

            client
                .post()
                .uri(edge("/voidchat.testing.v1.ProbeService/Echo?$query"))
                .header(HttpHeaders.CONTENT_TYPE, "application/grpc")
                .header("te", "trailers")
                .bodyValue(byteArrayOf(0, 0, 0, 0, 0))
                .exchange()
                .expectProblem(HttpStatus.NOT_FOUND, EdgeErrorCodes.UNKNOWN_ROUTE)

            noStubReceived(query)
        }

        companion object {
            private val canary = StubUpstream.start()
            private val identity = StubUpstream.start()

            /** The Redis database of this class's edge. */

            private val redisUrl = isolatedRedisUrl()

            @JvmStatic
            @DynamicPropertySource
            fun edge(registry: DynamicPropertyRegistry) =
                registerEdge(
                    registry,
                    redisUrl = redisUrl,
                    routes =
                        listOf(
                            RouteSpec(id = "canary", paths = listOf("/api/v1/canary/**"), uri = canary.uri),
                            RouteSpec(id = "identity", paths = listOf("/api/v1/auth/**"), uri = identity.uri),
                        ),
                    authUri = identity.uri.toString(),
                )
        }
    }
