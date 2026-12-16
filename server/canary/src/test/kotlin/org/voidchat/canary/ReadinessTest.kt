package org.voidchat.canary

import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.jsonObject
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.webtestclient.autoconfigure.AutoConfigureWebTestClient
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.springframework.test.web.reactive.server.WebTestClient
import org.voidchat.common.testing.TestInfra
import org.voidchat.common.testing.TestIssuer
import org.voidchat.common.testing.eventually
import org.voidchat.common.testing.whilePaused
import java.time.Duration
import kotlin.test.assertEquals
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.seconds

/**
 * canary's readiness probe against the real infrastructure: it covers the stores canary uses, goes down while the
 * database hangs, and comes back once it answers. It pauses the shared Postgres, so it must not run alongside other
 * test classes; JUnit runs classes one at a time.
 */
@SpringBootTest(
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = ["management.endpoint.health.group.readiness.show-components=always"],
)
@AutoConfigureWebTestClient
class ReadinessTest
    @Autowired
    constructor(
        client: WebTestClient,
    ) {
        // Longer than the indicators' 2 s timeout, so a probe answers before the client gives up.
        private val client = client.mutate().responseTimeout(Duration.ofSeconds(10)).build()

        @Test
        fun `readiness covers the database, Kafka and Redis`() {
            val body = Json.parseToJsonElement(readiness().second).jsonObject

            assertEquals(setOf("readinessState", "database", "kafka", "redis"), body.getValue("components").jsonObject.keys)
        }

        @Test
        fun `readiness is 503 while Postgres hangs and 200 again once it answers`() =
            runBlocking<Unit> {
                assertEquals(HTTP_OK, readiness().first)

                whilePaused(TestInfra.postgres) {
                    assertTrue(eventually(10.seconds) { readiness().first == HTTP_UNAVAILABLE }, "Readiness stayed up while Postgres hung")
                }

                assertTrue(eventually(60.seconds) { readiness().first == HTTP_OK }, "Readiness did not recover within a minute")
            }

        /** The readiness probe's status code and body. */
        private fun readiness(): Pair<Int, String> {
            val result =
                client
                    .get()
                    .uri("/actuator/health/readiness")
                    .exchange()
                    .returnResult(String::class.java)
            return result.status.value() to
                result.responseBody
                    .collectList()
                    .block()
                    .orEmpty()
                    .joinToString("")
        }

        companion object {
            private const val HTTP_OK = 200
            private const val HTTP_UNAVAILABLE = 503

            @JvmStatic
            @DynamicPropertySource
            fun infra(registry: DynamicPropertyRegistry) {
                TestInfra.register(registry, database = "canary_readiness")
                TestIssuer.shared.register(registry)
            }
        }
    }
