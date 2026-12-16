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
import java.time.Duration
import kotlin.test.assertEquals
import kotlin.test.assertTrue
import kotlin.time.TimeSource
import kotlin.time.toJavaDuration

/** Services that are down, slow, or drop the connection, as problem details; and no retries. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@AutoConfigureWebTestClient
class UpstreamFailureTest
    @Autowired
    constructor(
        private val client: WebTestClient,
    ) {
        @Test
        fun `a stopped upstream is 503 upstream_unavailable`() {
            client
                .get()
                .uri("/api/v1/stopped/things")
                .headers { it.setBearerAuth(tokenFor()) }
                .exchange()
                .expectProblem(HttpStatus.SERVICE_UNAVAILABLE, EdgeErrorCodes.UPSTREAM_UNAVAILABLE)
        }

        @Test
        fun `an upstream slower than the route timeout is 504 upstream_timeout after about the timeout`() {
            val started = TimeSource.Monotonic.markNow()

            client
                .get()
                .uri("/api/v1/slow/things?${marker()}")
                .headers { it.setBearerAuth(tokenFor()) }
                .exchange()
                .expectProblem(HttpStatus.GATEWAY_TIMEOUT, EdgeErrorCodes.UPSTREAM_TIMEOUT)

            val elapsed = started.elapsedNow().toJavaDuration()
            assertTrue(elapsed >= ROUTE_TIMEOUT && elapsed < ROUTE_TIMEOUT + Duration.ofSeconds(1), "Answered after $elapsed")
        }

        @Test
        fun `a POST whose upstream drops the connection reached it once`() {
            val query = marker()

            client
                .post()
                .uri("/api/v1/dropping/things?$query")
                .headers { it.setBearerAuth(tokenFor()) }
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("""{"amount":100}""")
                .exchange()
                .expectProblem(HttpStatus.SERVICE_UNAVAILABLE, EdgeErrorCodes.UPSTREAM_UNAVAILABLE)

            assertEquals(1, dropping.requestsMarked(query).size)
        }

        @Test
        fun `a POST that the upstream drops on a reused connection reached it once`() {
            val query = marker()

            // The first answer leaves the connection open in edge's pool; the POST goes out on it and is dropped.
            client
                .get()
                .uri("/api/v1/flaky/things?${marker()}")
                .headers { it.setBearerAuth(tokenFor()) }
                .exchange()
                .expectStatus()
                .isOk
            client
                .post()
                .uri("/api/v1/flaky/things?$DROP&$query")
                .headers { it.setBearerAuth(tokenFor()) }
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("""{"amount":100}""")
                .exchange()
                .expectProblem(HttpStatus.SERVICE_UNAVAILABLE, EdgeErrorCodes.UPSTREAM_UNAVAILABLE)

            assertEquals(1, flaky.requestsMarked(query).size)
        }

        @Test
        fun `a GET whose upstream drops the connection is not retried either`() {
            val query = marker()

            client
                .get()
                .uri("/api/v1/dropping/things?$query")
                .headers { it.setBearerAuth(tokenFor()) }
                .exchange()
                .expectProblem(HttpStatus.SERVICE_UNAVAILABLE, EdgeErrorCodes.UPSTREAM_UNAVAILABLE)

            assertEquals(1, dropping.requestsMarked(query).size)
        }

        companion object {
            private val ROUTE_TIMEOUT: Duration = Duration.ofMillis(500)

            private val stopped = StubUpstream.start().also { it.close() }
            private val slow = StubUpstream.start { StubBehaviour.Reply(delay = Duration.ofSeconds(5)) }
            private val dropping = StubUpstream.start { StubBehaviour.Drop }
            private const val DROP = "drop=1"
            private val flaky = StubUpstream.start { if (DROP in it.rawQuery.orEmpty()) StubBehaviour.Drop else StubBehaviour.Reply() }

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
                            RouteSpec(id = "stopped", paths = listOf("/api/v1/stopped/**"), uri = stopped.uri),
                            RouteSpec(id = "slow", paths = listOf("/api/v1/slow/**"), uri = slow.uri, timeout = ROUTE_TIMEOUT),
                            RouteSpec(id = "dropping", paths = listOf("/api/v1/dropping/**"), uri = dropping.uri),
                            RouteSpec(id = "flaky", paths = listOf("/api/v1/flaky/**"), uri = flaky.uri),
                        ),
                )
        }
    }
