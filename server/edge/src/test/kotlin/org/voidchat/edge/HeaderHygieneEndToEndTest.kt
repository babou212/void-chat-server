package org.voidchat.edge

import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.beans.factory.annotation.Value
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.webtestclient.autoconfigure.AutoConfigureWebTestClient
import org.springframework.http.HttpHeaders
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.springframework.test.web.reactive.server.WebTestClient
import java.net.URI
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/** The header rules of [HeaderHygieneTest], end to end through edge to a stub service. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@AutoConfigureWebTestClient
class HeaderHygieneEndToEndTest
    @Autowired
    constructor(
        private val client: WebTestClient,
        @param:Value("\${local.server.port}") private val port: Int,
    ) {
        @Test
        fun `end to end, a forged X-User-Id and forwarded headers from an untrusted address never reach the upstream`() {
            val query = marker()
            val token = tokenFor()

            val response =
                client
                    .get()
                    .uri(URI("http://localhost:$port/api/v1/canary/pings?$query"))
                    .headers { it.setBearerAuth(token) }
                    .header(USER_ID_HEADER, "1")
                    .header("X-Forwarded-For", "203.0.113.99")
                    .header("X-Forwarded-Host", "evil.example")
                    .header("Forwarded", "for=203.0.113.99")
                    .header("X-Request-Id", "edge-hygiene-1")
                    .exchange()
                    .expectStatus()
                    .isOk
                    .returnResult(String::class.java)

            val received = canary.requestsMarked(query).single()
            assertTrue(received.header(USER_ID_HEADER).isEmpty())
            assertTrue(received.header("X-Forwarded-Host").isEmpty())
            assertTrue(received.header("Forwarded").isEmpty())
            // The test client is on loopback, which is not a trusted proxy: its forwarded-for is not believed.
            assertTrue(received.header("X-Forwarded-For").single().let { checkNotNull(parseAddress(it)).isLoopbackAddress })
            assertEquals(listOf("edge-hygiene-1"), received.header("X-Request-Id"))
            assertEquals(listOf("Bearer $token"), received.header(HttpHeaders.AUTHORIZATION))
            assertEquals(listOf("edge-hygiene-1"), response.responseHeaders["X-Request-Id"])
        }

        companion object {
            /** Answers with its own X-Request-Id, as every service's chassis does. */
            private val canary =
                StubUpstream.start { request ->
                    StubBehaviour.Reply(
                        headers =
                            mapOf(
                                "X-Request-Id" to request.header("X-Request-Id").first(),
                            ),
                    )
                }

            /** The Redis database of this class's edge. */

            private val redisUrl = isolatedRedisUrl()

            @JvmStatic
            @DynamicPropertySource
            fun edge(registry: DynamicPropertyRegistry) =
                registerEdge(
                    registry,
                    routes = listOf(RouteSpec(id = "canary", paths = listOf("/api/v1/canary/**"), uri = canary.uri)),
                    redisUrl = redisUrl,
                )
        }
    }
