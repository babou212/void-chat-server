package org.voidchat.edge

import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.webtestclient.autoconfigure.AutoConfigureWebTestClient
import org.springframework.http.HttpStatus
import org.springframework.http.MediaType
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.springframework.test.web.reactive.server.WebTestClient
import org.voidchat.edge.ratelimit.BUCKET_HEADER
import kotlin.test.assertTrue

/**
 * On a cloud platform Boot detects, such as Kubernetes (any pod has KUBERNETES_SERVICE_HOST), Boot would let the web
 * server take the client address from the first X-Forwarded-For entry. edge decides the client address itself, from
 * its trusted proxies only, whatever the platform.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = ["spring.main.cloud-platform=kubernetes"])
@AutoConfigureWebTestClient
class CloudPlatformTest
    @Autowired
    constructor(
        private val client: WebTestClient,
    ) {
        @Test
        fun `a forged X-Forwarded-For from an untrusted address does not change the rate-limit key`() {
            // Loopback is not a trusted proxy here, so every request is keyed by loopback, whatever it claims.
            val register = { forwardedFor: String ->
                client
                    .post()
                    .uri("/api/v1/auth/register?${marker()}")
                    .header(X_FORWARDED_FOR, forwardedFor)
                    .header(FORWARDED_HEADER, "for=$forwardedFor")
                    .contentType(MediaType.APPLICATION_JSON)
                    .bodyValue("{}")
                    .exchange()
            }

            (1..3).forEach {
                register("198.51.100.$it")
                    .expectStatus()
                    .isOk
                    .expectHeader()
                    .valueEquals(BUCKET_HEADER, "auth.register")
            }
            register("198.51.100.200").expectProblem(HttpStatus.TOO_MANY_REQUESTS, EdgeErrorCodes.RATE_LIMITED)
        }

        @Test
        fun `the service is told the connection's address, not the forged one`() {
            val query = marker()

            client
                .get()
                .uri("/api/v1/canary/pings?$query")
                .headers { it.setBearerAuth(tokenFor()) }
                .header(X_FORWARDED_FOR, "203.0.113.99")
                .exchange()
                .expectStatus()
                .isOk

            val forwardedFor = canary.requestsMarked(query).single().header(X_FORWARDED_FOR)
            assertTrue(forwardedFor.single().let { checkNotNull(parseAddress(it)).isLoopbackAddress }, forwardedFor.toString())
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
