package org.voidchat.canary

import kotlinx.coroutines.flow.toList
import org.springframework.http.HttpStatus
import org.springframework.http.MediaType
import org.springframework.r2dbc.core.DatabaseClient
import org.springframework.r2dbc.core.awaitSingle
import org.springframework.r2dbc.core.awaitSingleOrNull
import org.springframework.r2dbc.core.flow
import org.springframework.test.web.reactive.server.WebTestClient
import org.voidchat.common.events.Topics
import org.voidchat.common.events.toEventKey
import org.voidchat.common.observability.TRACE_PARENT_HEADER
import org.voidchat.common.testing.KafkaProbe
import org.voidchat.common.testing.ProbeRecord
import org.voidchat.common.testing.TestIssuer
import org.voidchat.common.testing.eventually
import org.voidchat.proto.canary.v1.CanaryEvent
import org.voidchat.proto.canary.v1.Pinged
import org.voidchat.protocol.ProblemBody
import org.voidchat.protocol.ProtocolJson
import org.voidchat.protocol.Snowflake
import org.voidchat.protocol.canary.CanaryPingDto
import org.voidchat.protocol.canary.CreateCanaryPingRequest
import java.time.Instant
import kotlin.random.Random
import kotlin.test.assertEquals
import kotlin.test.assertTrue
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds

/** U+1F44B, one code point written as two UTF-16 units. */
const val WAVE = "\uD83D\uDC4B"

/** A user id no other test uses, so a test can pick out its own rows and records. */
fun newUserId(): Snowflake = Snowflake(Random.nextLong(1, Long.MAX_VALUE))

/** The JSON body of a ping with [text], as an app sends it. */
fun pingRequest(text: String): String = ProtocolJson.encodeToString(CreateCanaryPingRequest.serializer(), CreateCanaryPingRequest(text))

/**
 * Posts a ping with [text] as [userId], with a valid token from [TestIssuer.shared], and in the trace [traceParent]
 * names when one is given.
 */
fun WebTestClient.postPing(
    userId: Snowflake,
    text: String,
    traceParent: String? = null,
): WebTestClient.ResponseSpec =
    post()
        .uri(PINGS_PATH)
        .headers { headers ->
            headers.setBearerAuth(TestIssuer.shared.token(userId.value))
            traceParent?.let { headers.set(TRACE_PARENT_HEADER, it) }
        }.contentType(MediaType.APPLICATION_JSON)
        .bodyValue(pingRequest(text))
        .exchange()

/** Expects 201 with a JSON body, and returns the ping in it. */
fun WebTestClient.ResponseSpec.expectCreatedPing(): CanaryPingDto =
    expectStatus()
        .isCreated
        .expectHeader()
        .contentType(MediaType.APPLICATION_JSON)
        .bodyText()
        .let { ProtocolJson.decodeFromString(CanaryPingDto.serializer(), it) }

/** Expects a problem+json response with [status] and [code], and returns its body. */
fun WebTestClient.ResponseSpec.expectProblem(
    status: HttpStatus,
    code: String,
): ProblemBody {
    val text =
        expectStatus()
            .isEqualTo(status)
            .expectHeader()
            .contentType(MediaType.APPLICATION_PROBLEM_JSON)
            .bodyText()
    val body = ProtocolJson.decodeFromString(ProblemBody.serializer(), text)
    assertEquals(code, body.code, text)
    assertEquals(status.value(), body.status, text)
    return body
}

/** The response body as text. */
fun WebTestClient.ResponseSpec.bodyText(): String =
    expectBody(String::class.java)
        .returnResult()
        .responseBody
        .orEmpty()

/** The `created_at` column of ping [id], or null when there is no such ping. */
suspend fun DatabaseClient.createdAtOf(id: Snowflake): Instant? =
    sql("SELECT created_at FROM pings WHERE id = :id")
        .bind("id", id.value)
        .map { row -> checkNotNull(row.get("created_at", Instant::class.java)) }
        .awaitSingleOrNull()

/** The ids of [userId]'s pings, in id order. */
suspend fun DatabaseClient.pingIdsOf(userId: Snowflake): List<Snowflake> =
    sql("SELECT id FROM pings WHERE user_id = :userId ORDER BY id")
        .bind("userId", userId.value)
        .map { row -> Snowflake(checkNotNull(row.get("id", Long::class.javaObjectType))) }
        .flow()
        .toList()

/** How many events are still waiting in the outbox. */
suspend fun DatabaseClient.outboxSize(): Long =
    sql("SELECT count(*) AS n FROM outbox")
        .map { row -> checkNotNull(row.get("n", Long::class.javaObjectType)) }
        .awaitSingle()

/**
 * Waits until the outbox is empty. The relay deletes a row only once Kafka has acknowledged its record, so every
 * event appended before this call is then on its topic.
 */
suspend fun DatabaseClient.awaitOutboxDrained() =
    assertTrue(
        eventually(10.seconds) {
            outboxSize() == 0L
        },
        "The outbox did not drain in 10 s",
    )

/** Everything on `canary.events`, read for [timeout] from the start of every partition. */
fun canaryEvents(timeout: Duration = 3.seconds): List<ProbeRecord> = KafkaProbe().use { it.collect(Topics.CANARY_EVENTS, timeout) }

/** The records on `canary.events` keyed by [userId]. */
fun publishedFor(userId: Snowflake): List<ProbeRecord> = canaryEvents().filter { it.key().contentEquals(userId.toEventKey()) }

/** The traceparent header of this record, if it has one. */
fun ProbeRecord.traceParent(): String? = headers().lastHeader(TRACE_PARENT_HEADER)?.value()?.decodeToString()

/** The `Pinged` event in this record. */
fun ProbeRecord.pinged(): Pinged = CanaryEvent.parseFrom(value()).pinged
