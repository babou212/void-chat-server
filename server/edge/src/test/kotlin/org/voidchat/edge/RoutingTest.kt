package org.voidchat.edge

import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.beans.factory.annotation.Value
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.webtestclient.autoconfigure.AutoConfigureWebTestClient
import org.springframework.http.HttpHeaders
import org.springframework.http.HttpStatus
import org.springframework.http.MediaType
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.springframework.test.web.reactive.server.WebTestClient
import org.voidchat.protocol.ProtocolJson
import org.voidchat.protocol.gateway.GatewayAddressDto
import java.net.URI
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/** The route table and the auth host, with stub services behind edge. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@AutoConfigureWebTestClient
class RoutingTest
    @Autowired
    constructor(
        private val client: WebTestClient,
        @param:Value("\${local.server.port}") private val port: Int,
        @param:Value("\${local.management.port:\${local.server.port}}") private val managementPort: Int,
    ) {
        private fun edge(pathAndQuery: String): URI = URI("http://localhost:$port$pathAndQuery")

        @Test
        fun `each configured prefix reaches its upstream with path, query and body unchanged`() {
            listOf(canary to "/api/v1/canary/pings/a%20b", identity to "/api/v1/auth/sessions/@me").forEach { (stub, path) ->
                val query = "${marker()}&text=caf%C3%A9&slash=%2F&plus=a+b&empty="
                val body = """{"text":"héllo"}"""

                client
                    .put()
                    .uri(edge("$path?$query"))
                    .headers { it.setBearerAuth(tokenFor()) }
                    .contentType(MediaType.APPLICATION_JSON)
                    .bodyValue(body)
                    .exchange()
                    .expectStatus()
                    .isOk

                val received = stub.requests().single { it.rawQuery == query }
                assertEquals("PUT", received.method)
                assertEquals(path, received.rawPath)
                assertEquals(body, received.bodyText())
            }
        }

        @Test
        fun `a request for the auth host reaches identity`() {
            val query = marker()

            client
                .get()
                .uri(edge("/oauth2/authorize?$query"))
                .header(HttpHeaders.HOST, AUTH_HOST)
                .exchange()
                .expectStatus()
                .isOk

            val received = identity.requestsMarked(query).single()
            assertEquals("/oauth2/authorize", received.rawPath)
            // identity builds its sign-in links from the host the browser used.
            assertEquals(listOf(AUTH_HOST), received.header(HttpHeaders.HOST))
            assertTrue(canary.requestsMarked(query).isEmpty())
        }

        @Test
        fun `the same path on the API host is 404 unknown_route and reaches nothing`() {
            val query = marker()

            client
                .get()
                .uri(edge("/oauth2/authorize?$query"))
                .exchange()
                .expectProblem(HttpStatus.NOT_FOUND, EdgeErrorCodes.UNKNOWN_ROUTE)

            assertTrue(identity.requestsMarked(query).isEmpty())
            assertTrue(canary.requestsMarked(query).isEmpty())
        }

        @Test
        fun `GET api v1 gateway returns the configured url without a token`() {
            val text =
                client
                    .get()
                    .uri(GATEWAY_ADDRESS_PATH)
                    .exchange()
                    .expectStatus()
                    .isOk
                    .expectHeader()
                    .contentType(MediaType.APPLICATION_JSON)
                    .bodyText()

            assertEquals(GatewayAddressDto(GATEWAY_URL), ProtocolJson.decodeFromString(GatewayAddressDto.serializer(), text))
        }

        @Test
        fun `no API path is served on the auth host, edge's own gateway address included`() {
            val query = marker()

            client
                .post()
                .uri(edge("/api/v1/auth/register?$query"))
                .header(HttpHeaders.HOST, AUTH_HOST)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{}")
                .exchange()
                .expectProblem(HttpStatus.NOT_FOUND, EdgeErrorCodes.UNKNOWN_ROUTE)
            listOf(GATEWAY_ADDRESS_PATH, "/api/v1/canary/pings", "/api/v1/auth/sessions/@me").forEach { path ->
                client
                    .get()
                    .uri(edge("$path?$query"))
                    .header(HttpHeaders.HOST, AUTH_HOST)
                    .headers { it.setBearerAuth(tokenFor()) }
                    .exchange()
                    .expectProblem(HttpStatus.NOT_FOUND, EdgeErrorCodes.UNKNOWN_ROUTE)
            }

            assertTrue(identity.requestsMarked(query).isEmpty())
            assertTrue(canary.requestsMarked(query).isEmpty())
        }

        @Test
        fun `the actuator is not on the public port, on either host, only on the management port`() {
            listOf(null, AUTH_HOST).forEach { host ->
                listOf("/actuator/prometheus", "/actuator/health", "/actuator/health/readiness").forEach { path ->
                    client
                        .get()
                        .uri(edge(path))
                        .headers { headers -> host?.let { headers.set(HttpHeaders.HOST, it) } }
                        .exchange()
                        .expectProblem(HttpStatus.NOT_FOUND, EdgeErrorCodes.UNKNOWN_ROUTE)
                }
            }

            val management = WebTestClient.bindToServer().baseUrl("http://localhost:$managementPort").build()
            management
                .get()
                .uri("/actuator/prometheus")
                .exchange()
                .expectStatus()
                .isOk
            management
                .get()
                .uri("/actuator/health/readiness")
                .exchange()
                .expectStatus()
                .isOk
        }

        @Test
        fun `a WebSocket upgrade is not proxied, the service gets a plain request`() {
            val query = marker()

            client
                .get()
                .uri(edge("/api/v1/canary/pings?$query"))
                .headers { it.setBearerAuth(tokenFor()) }
                .header(HttpHeaders.CONNECTION, "Upgrade")
                .header(HttpHeaders.UPGRADE, "websocket")
                .header("Sec-WebSocket-Version", "13")
                .header("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
                .exchange()
                .expectStatus()
                .isOk

            val received = canary.requestsMarked(query).single()
            assertTrue(received.header(HttpHeaders.UPGRADE).isEmpty(), received.headers.toString())
        }

        companion object {
            private const val GATEWAY_URL = "wss://gateway.test.example/gateway"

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
                    settings = mapOf("voidchat.edge.gateway-url" to GATEWAY_URL),
                )
        }
    }
