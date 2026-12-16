package org.voidchat.canary

import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.webtestclient.autoconfigure.AutoConfigureWebTestClient
import org.springframework.http.HttpStatus
import org.springframework.http.MediaType
import org.springframework.r2dbc.core.DatabaseClient
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.springframework.test.web.reactive.server.WebTestClient
import org.voidchat.common.events.toEventKey
import org.voidchat.common.observability.parseTraceParent
import org.voidchat.common.observability.traceParentOf
import org.voidchat.common.testing.TestInfra
import org.voidchat.common.testing.TestIssuer
import org.voidchat.common.web.CommonErrorCodes
import org.voidchat.proto.canary.v1.pinged
import org.voidchat.protocol.Snowflake
import java.util.UUID
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.time.toJavaInstant

/** The ping API on a real port, against real Postgres, Kafka and Redis, with tokens from [TestIssuer.shared]. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@AutoConfigureWebTestClient
class PingApiTest
    @Autowired
    constructor(
        private val client: WebTestClient,
        private val db: DatabaseClient,
    ) {
        @Test
        fun `a valid ping returns 201, and created_at is the id's timestamp in the response and in the table`() =
            runBlocking<Unit> {
                val user = newUserId()

                val ping = client.postPing(user, "  hello $WAVE\n ").expectCreatedPing()

                assertEquals(user, ping.userId)
                assertEquals("hello $WAVE", ping.text)
                assertEquals(Snowflake.timestampOf(ping.id), ping.createdAt)
                assertEquals(Snowflake.timestampOf(ping.id).toJavaInstant(), db.createdAtOf(ping.id))
            }

        @Test
        fun `exactly one record appears on canary_events, keyed by the user id, with the ping's id and text`() =
            runBlocking<Unit> {
                val user = newUserId()

                val ping = client.postPing(user, "published").expectCreatedPing()
                db.awaitOutboxDrained()

                val records = canaryEvents().filter { it.pinged().id == ping.id.value }
                assertEquals(1, records.size, "Records with the ping's id: ${records.size}")
                assertContentEquals(user.toEventKey(), records.single().key())
                assertEquals(
                    pinged {
                        id = ping.id.value
                        userId = user.value
                        text = "published"
                    },
                    records.single().pinged(),
                )
            }

        @Test
        fun `the record continues the trace of the request that posted the ping`() =
            runBlocking<Unit> {
                val user = newUserId()
                val traceId = UUID.randomUUID().toString().replace("-", "")
                val caller =
                    traceParentOf(
                        traceId,
                        UUID
                            .randomUUID()
                            .toString()
                            .replace("-", "")
                            .take(16),
                        sampled = true,
                    )

                client.postPing(user, "traced", traceParent = caller).expectCreatedPing()
                db.awaitOutboxDrained()

                val published = parseTraceParent(assertNotNull(publishedFor(user).single().traceParent())).getOrNull()
                assertEquals(traceId, published?.traceId, "The record carries the caller's trace")
            }

        @Test
        fun `empty or over-long text returns 400 invalid_text, and no row and no event are written`() =
            runBlocking<Unit> {
                val user = newUserId()

                listOf("", " \t\n ", "a".repeat(201), WAVE.repeat(201)).forEach { text ->
                    client.postPing(user, text).expectProblem(HttpStatus.BAD_REQUEST, CanaryErrorCodes.INVALID_TEXT)
                }
                // Once a later ping by the same user is out, the relay has had its chance to publish anything before it.
                val valid = client.postPing(user, "valid").expectCreatedPing()
                db.awaitOutboxDrained()

                assertEquals(listOf(valid.id), db.pingIdsOf(user))
                assertEquals(listOf(valid.id.value), publishedFor(user).map { it.pinged().id })
            }

        @Test
        fun `a request without a token returns 401`() {
            client
                .post()
                .uri(PINGS_PATH)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(pingRequest("hello"))
                .exchange()
                .expectProblem(HttpStatus.UNAUTHORIZED, CommonErrorCodes.UNAUTHENTICATED)
        }

        companion object {
            @JvmStatic
            @DynamicPropertySource
            fun infra(registry: DynamicPropertyRegistry) {
                TestInfra.register(registry, database = "canary_ping_api")
                TestIssuer.shared.register(registry)
            }
        }
    }
