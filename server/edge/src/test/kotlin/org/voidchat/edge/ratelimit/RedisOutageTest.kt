package org.voidchat.edge.ratelimit

import io.micrometer.core.instrument.MeterRegistry
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.beans.factory.annotation.Value
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.webtestclient.autoconfigure.AutoConfigureWebTestClient
import org.springframework.http.HttpStatus
import org.springframework.http.MediaType
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.springframework.test.web.reactive.server.WebTestClient
import org.voidchat.common.testing.TestInfra
import org.voidchat.common.testing.whilePaused
import org.voidchat.edge.RouteSpec
import org.voidchat.edge.StubUpstream
import org.voidchat.edge.header
import org.voidchat.edge.isolatedRedisUrl
import org.voidchat.edge.newUserId
import org.voidchat.edge.registerEdge
import org.voidchat.edge.tokenFor
import kotlin.test.assertEquals
import kotlin.test.assertTrue
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.TimeSource

/** Without Redis, each edge instance limits on its own, with the same numbers. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@AutoConfigureWebTestClient
class RedisOutageTest
    @Autowired
    constructor(
        private val client: WebTestClient,
        private val meters: MeterRegistry,
        @param:Value("\${local.management.port:\${local.server.port}}") private val managementPort: Int,
    ) {
        private data class Answer(
            val status: Int,
            val bucket: String?,
            val took: Duration,
        )

        private fun send(
            token: String,
            channel: Long,
        ): Answer {
            val started = TimeSource.Monotonic.markNow()
            val response =
                client
                    .post()
                    .uri("/api/v1/channels/$channel/messages")
                    .headers { it.setBearerAuth(token) }
                    .contentType(MediaType.APPLICATION_JSON)
                    .bodyValue("""{"content":"hello"}""")
                    .exchange()
            val status = response.returnResult(String::class.java).status.value()
            return Answer(status, response.header(BUCKET_HEADER), started.elapsedNow())
        }

        private fun fallbacks(): Double = meters.find(FALLBACK_METER).counter()?.count() ?: 0.0

        private fun degraded(): Double? = meters.find(DEGRADED_METER).gauge()?.value()

        @Test
        fun `requests still pass and the in-memory limit applies`() {
            val token = tokenFor()
            // Through Redis first, so the connection and the script are warm.
            assertEquals(HttpStatus.OK.value(), send(token, newUserId()).status)
            val before = fallbacks()
            val channel = newUserId()

            val (answers, degradedWhilePaused) = whilePaused(TestInfra.redis) { List(6) { send(token, channel) } to degraded() }

            assertEquals(listOf(200, 200, 200, 200, 200, 429), answers.map { it.status }, answers.toString())
            assertEquals("messages.send", answers.last().bucket)
            assertTrue(answers.all { it.took < 500.milliseconds }, answers.toString())
            assertTrue(fallbacks() > before, "The fallback counter stayed at $before")
            assertEquals(1.0, degradedWhilePaused)
        }

        @Test
        fun `edge stays ready while Redis is paused, as Redis has a fallback and is no member of the readiness probe`() {
            val management = WebTestClient.bindToServer().baseUrl("http://localhost:$managementPort").build()
            val readiness = {
                management
                    .get()
                    .uri("/actuator/health/readiness")
                    .exchange()
                    .returnResult(String::class.java)
                    .status
                    .value()
            }

            val whilePaused = whilePaused(TestInfra.redis) { readiness() }

            assertEquals(HttpStatus.OK.value(), whilePaused)
        }

        companion object {
            private val messages = StubUpstream.start()

            /** The Redis database of this class's edge. */

            private val redisUrl = isolatedRedisUrl()

            @JvmStatic
            @DynamicPropertySource
            fun edge(registry: DynamicPropertyRegistry) =
                registerEdge(
                    registry,
                    redisUrl = redisUrl,
                    routes = listOf(RouteSpec(id = "channels", paths = listOf("/api/v1/channels/**"), uri = messages.uri)),
                )
        }
    }
