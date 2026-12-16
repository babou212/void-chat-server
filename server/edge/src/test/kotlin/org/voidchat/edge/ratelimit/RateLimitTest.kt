package org.voidchat.edge.ratelimit

import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.beans.factory.annotation.Value
import org.springframework.boot.builder.SpringApplicationBuilder
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.webtestclient.autoconfigure.AutoConfigureWebTestClient
import org.springframework.context.ApplicationContextInitializer
import org.springframework.context.support.GenericApplicationContext
import org.springframework.http.HttpHeaders
import org.springframework.http.HttpStatus
import org.springframework.http.MediaType
import org.springframework.http.client.ReactorResourceFactory
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.springframework.test.web.reactive.server.WebTestClient
import org.springframework.web.reactive.function.client.WebClient
import org.voidchat.edge.EdgeApplication
import org.voidchat.edge.EdgeErrorCodes
import org.voidchat.edge.RouteSpec
import org.voidchat.edge.StubUpstream
import org.voidchat.edge.edgeSettings
import org.voidchat.edge.expectProblem
import org.voidchat.edge.header
import org.voidchat.edge.isolatedRedisUrl
import org.voidchat.edge.newUserId
import org.voidchat.edge.tokenFor
import org.voidchat.protocol.ProblemBody
import org.voidchat.protocol.ProtocolJson
import reactor.core.publisher.Flux
import java.time.Duration
import java.util.function.Supplier
import kotlin.test.assertEquals
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds
import kotlin.time.TimeMark
import kotlin.time.TimeSource

/** Rate limits end to end, on the starting buckets of application.yaml, against Redis. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@AutoConfigureWebTestClient
class RateLimitTest
    @Autowired
    constructor(
        private val client: WebTestClient,
        @param:Value("\${local.server.port}") private val port: Int,
    ) {
        private fun send(
            token: String,
            channel: Long,
            through: WebTestClient = client,
        ): WebTestClient.ResponseSpec =
            through
                .post()
                .uri("/api/v1/channels/$channel/messages")
                .headers { it.setBearerAuth(token) }
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("""{"content":"hello"}""")
                .exchange()

        private fun sleepUntil(mark: TimeMark) = Thread.sleep((-mark.elapsedNow()).inWholeMilliseconds.coerceAtLeast(0))

        @Test
        fun `the sixth send in one channel within 5 s is 429 with retry_after correct to 100 ms, and another channel is unaffected`() {
            val token = tokenFor()
            val channel = newUserId()

            repeat(5) { send(token, channel).expectStatus().isOk }
            val refused =
                send(token, channel)
                    .expectHeader()
                    .valueEquals(BUCKET_HEADER, "messages.send")
                    .expectHeader()
                    .valueEquals(HttpHeaders.RETRY_AFTER, "1")
                    .expectProblem(HttpStatus.TOO_MANY_REQUESTS, EdgeErrorCodes.RATE_LIMITED)
            val refusedAt = TimeSource.Monotonic.markNow()

            // Five per 5 s is one token a second; the five sends took a little of that second.
            val retryAfter = checkNotNull(refused.retryAfter).seconds
            assertTrue(retryAfter > 500.milliseconds && retryAfter <= 1.seconds, "retry_after $retryAfter")
            assertEquals(false, refused.global)
            send(token, newUserId()).expectStatus().isOk

            sleepUntil(refusedAt + retryAfter - 100.milliseconds)
            send(token, channel).expectStatus().isEqualTo(HttpStatus.TOO_MANY_REQUESTS)
            sleepUntil(refusedAt + retryAfter)
            send(token, channel).expectStatus().isOk
        }

        @Test
        fun `a trailing slash or a leading zero does not make another bucket`() {
            val token = tokenFor()
            val channel = newUserId()
            val post = { path: String ->
                client
                    .post()
                    .uri(path)
                    .headers { it.setBearerAuth(token) }
                    .contentType(MediaType.APPLICATION_JSON)
                    .bodyValue("""{"content":"hello"}""")
                    .exchange()
            }

            listOf("/api/v1/channels/$channel/messages", "/api/v1/channels/$channel/messages/", "/api/v1/channels/00$channel/messages")
                .flatMap { listOf(it, it) }
                .take(5)
                .forEach { path -> post(path).expectStatus().isOk }
            post("/api/v1/channels/$channel/messages/").expectProblem(HttpStatus.TOO_MANY_REQUESTS, EdgeErrorCodes.RATE_LIMITED)
        }

        @Test
        fun `limit headers are present and count down`() {
            val token = tokenFor()
            val channel = newUserId()

            val remaining =
                List(3) {
                    send(token, channel)
                        .expectStatus()
                        .isOk
                        .expectHeader()
                        .valueEquals(LIMIT_HEADER, "5")
                        .expectHeader()
                        .valueEquals(BUCKET_HEADER, "messages.send")
                        .expectHeader()
                        .valueMatches(RESET_AFTER_HEADER, """\d+\.\d{3}""")
                        .header(REMAINING_HEADER)
                }
            assertEquals(listOf("4", "3", "2"), remaining)

            // A route without a bucket of its own shows the user's global limit; an anonymous request the public one.
            client
                .get()
                .uri("/api/v1/channels/$channel")
                .headers { it.setBearerAuth(token) }
                .exchange()
                .expectStatus()
                .isOk
                .expectHeader()
                .valueEquals(BUCKET_HEADER, GLOBAL_BUCKET)
                .expectHeader()
                .valueEquals(LIMIT_HEADER, "50")
            client
                .get()
                .uri("/api/v1/gateway")
                .exchange()
                .expectStatus()
                .isOk
                .expectHeader()
                .valueEquals(BUCKET_HEADER, PUBLIC_BUCKET)
                .expectHeader()
                .valueEquals(LIMIT_HEADER, "120")
        }

        @Test
        fun `two edge instances share one count`() {
            val token = tokenFor()
            val channel = newUserId()
            // Free ports for both its servers: the API's and the actuator's.
            val arguments =
                (settings + ("server.port" to "0") + ("management.server.port" to "0")).map { (name, value) ->
                    "--$name=$value"
                }

            // Its own Reactor Netty resources: closing it must not dispose the global ones this test's edge runs on.
            val ownResources =
                ApplicationContextInitializer<GenericApplicationContext> { context ->
                    context.registerBean(
                        "reactorResourceFactory",
                        ReactorResourceFactory::class.java,
                        Supplier {
                            ReactorResourceFactory().apply {
                                isUseGlobalResources =
                                    false
                            }
                        },
                    )
                }

            SpringApplicationBuilder(EdgeApplication::class.java).initializers(ownResources).run(*arguments.toTypedArray()).use { second ->
                val other =
                    WebTestClient
                        .bindToServer()
                        .baseUrl(
                            "http://localhost:${second.environment.getProperty("local.server.port")}",
                        ).build()

                repeat(3) { send(token, channel).expectStatus().isOk }
                assertEquals(
                    listOf("1", "0"),
                    List(2) { send(token, channel, through = other).expectStatus().isOk.header(REMAINING_HEADER) },
                )
                send(token, channel, through = other).expectProblem(HttpStatus.TOO_MANY_REQUESTS, EdgeErrorCodes.RATE_LIMITED)
                send(token, channel).expectProblem(HttpStatus.TOO_MANY_REQUESTS, EdgeErrorCodes.RATE_LIMITED)
            }
        }

        @Test
        fun `a forged X-Forwarded-For from an untrusted address does not change the key`() {
            // Loopback is not a trusted proxy here, so every request is keyed by loopback, whatever it claims.
            val register = { forwardedFor: String ->
                client
                    .post()
                    .uri("/api/v1/auth/register")
                    .header("X-Forwarded-For", forwardedFor)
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
        fun `the global per-user limit refuses with global true`() {
            val token = tokenFor()
            val web = WebClient.create("http://localhost:$port")
            // One request first, so the burst finds Redis's connection and script warm and is decided there.
            client
                .get()
                .uri("/api/v1/channels/1")
                .headers { it.setBearerAuth(tokenFor()) }
                .exchange()
                .expectStatus()
                .isOk

            val answers =
                Flux
                    .range(0, BURST)
                    .flatMap({
                        web
                            .get()
                            .uri("/api/v1/channels/1")
                            .headers { it.setBearerAuth(token) }
                            .exchangeToMono { response ->
                                response.bodyToMono(String::class.java).defaultIfEmpty("").map { body ->
                                    Answer(response.statusCode().value(), response.headers().asHttpHeaders().getFirst(BUCKET_HEADER), body)
                                }
                            }
                    }, BURST)
                    .collectList()
                    .block(Duration.ofSeconds(30))
                    .orEmpty()

            val refused = answers.filter { it.status == HttpStatus.TOO_MANY_REQUESTS.value() }
            assertTrue(refused.isNotEmpty(), "No refusal among ${answers.map { it.status }}")
            assertTrue(answers.count { it.status == HttpStatus.OK.value() } >= 50, answers.map { it.status }.toString())
            refused.forEach { answer ->
                val problem = ProtocolJson.decodeFromString(ProblemBody.serializer(), answer.body)
                assertEquals(EdgeErrorCodes.RATE_LIMITED, problem.code)
                assertEquals(true, problem.global)
                assertEquals(GLOBAL_BUCKET, answer.bucket)
            }
        }

        private data class Answer(
            val status: Int,
            val bucket: String?,
            val body: String,
        )

        companion object {
            private const val BURST = 150

            private val messages = StubUpstream.start()
            private val identity = StubUpstream.start()
            private val routes =
                listOf(
                    RouteSpec(id = "channels", paths = listOf("/api/v1/channels/**"), uri = messages.uri),
                    RouteSpec(id = "identity", paths = listOf("/api/v1/auth/**"), uri = identity.uri),
                )

            /** Both instances of the two-instance test count in this database. */
            private val settings = edgeSettings(routes, redisUrl = isolatedRedisUrl(), authUri = identity.uri.toString())

            @JvmStatic
            @DynamicPropertySource
            fun edge(registry: DynamicPropertyRegistry) = settings.forEach { (name, value) -> registry.add(name) { value } }
        }
    }
