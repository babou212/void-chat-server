package org.voidchat.e2e

import arrow.core.getOrElse
import io.lettuce.core.RedisClient
import io.lettuce.core.api.sync.RedisCommands
import kotlinx.coroutines.future.await
import org.apache.kafka.clients.producer.RecordMetadata
import org.voidchat.common.events.EventHeaders
import org.voidchat.common.events.Topics
import org.voidchat.common.events.toEventKey
import org.voidchat.common.observability.TRACE_PARENT_HEADER
import org.voidchat.common.redis.RegistryKeys
import org.voidchat.common.testing.KafkaProbe
import org.voidchat.common.testing.TestInfra
import org.voidchat.common.testing.TestIssuer
import org.voidchat.common.testing.redisUrl
import org.voidchat.gateway.testing.GatewayFrame
import org.voidchat.gateway.testing.TestGatewayClient
import org.voidchat.proto.canary.v1.CanaryEvent
import org.voidchat.proto.canary.v1.canaryEvent
import org.voidchat.proto.canary.v1.pinged
import org.voidchat.protocol.ProtocolJson
import org.voidchat.protocol.Snowflake
import org.voidchat.protocol.canary.CanaryPingDto
import org.voidchat.protocol.canary.CreateCanaryPingRequest
import org.voidchat.protocol.gateway.DispatchTypes
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Instant
import java.util.UUID
import java.util.concurrent.ThreadLocalRandom
import java.util.concurrent.TimeUnit
import kotlin.test.assertEquals
import kotlin.test.fail
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds
import kotlin.time.toJavaDuration

/** The canary's ping route. */
const val PINGS_PATH = "/api/v1/canary/pings"

/** How long a test waits for one delivery once the spine is warm: generous, since only AC1 measures latency. */
val DELIVERY_TIMEOUT: Duration = 30.seconds

private val REQUEST_TIMEOUT = 10.seconds
private const val HTTP_CREATED = 201
private const val SEND_TIMEOUT_SECONDS = 10L

/** A user id no other test uses: the infrastructure, Redis included, is shared by every test class in the JVM. */
fun newUserId(): Long = ThreadLocalRandom.current().nextLong(1, Long.MAX_VALUE)

/** A valid access token for [userId], from the issuer every service of the spine trusts. */
fun tokenFor(userId: Long): String = TestIssuer.shared.token(userId)

/** A client connected to the gateway at [url]; fails the test if the handshake is refused. */
suspend fun connectClient(url: URI): TestGatewayClient =
    TestGatewayClient.connect(url).getOrElse { refused -> fail("The gateway at $url refused the handshake: $refused") }

/**
 * Posts a ping with [text] to the canary at [canary] with [token], as an app does, in the trace [traceParent] names
 * when one is given; fails the test unless it is created.
 */
suspend fun HttpClient.postPing(
    canary: URI,
    token: String,
    text: String,
    traceParent: String? = null,
): CanaryPingDto {
    val body = ProtocolJson.encodeToString(CreateCanaryPingRequest.serializer(), CreateCanaryPingRequest(text))
    val request =
        HttpRequest
            .newBuilder(canary.resolve(PINGS_PATH))
            .header("Authorization", "Bearer $token")
            .header("Content-Type", "application/json")
            .apply { traceParent?.let { header(TRACE_PARENT_HEADER, it) } }
            .timeout(REQUEST_TIMEOUT.toJavaDuration())
            .POST(HttpRequest.BodyPublishers.ofString(body))
            .build()
    val response = sendAsync(request, HttpResponse.BodyHandlers.ofString()).await()
    assertEquals(HTTP_CREATED, response.statusCode(), "POST $PINGS_PATH answered ${response.body()}")
    return ProtocolJson.decodeFromString(CanaryPingDto.serializer(), response.body())
}

/** The ping a CANARY_PING frame carries; fails the test for any other frame. */
fun GatewayFrame.ping(): CanaryPingDto {
    assertEquals(DispatchTypes.CANARY_PING, t, "Expected a ping, got $this")
    return ProtocolJson.decodeFromJsonElement(CanaryPingDto.serializer(), d)
}

/** The next DISPATCH, which must be a ping. */
suspend fun TestGatewayClient.nextPing(timeout: Duration = DELIVERY_TIMEOUT): CanaryPingDto = nextDispatch(timeout).ping()

/** A canary event as the canary service publishes it: ping [pingId] with [text] by [author]. */
fun canaryPing(
    pingId: Long,
    author: Long,
    text: String,
): CanaryEvent =
    canaryEvent {
        pinged =
            pinged {
                id = pingId
                userId = author
                this.text = text
            }
    }

/**
 * Sends [event] to canary.events as event [eventId], keyed by [author] as canary keys its events, and waits for the
 * broker to take it. Events sent under one key share a partition, so fanout handles them in the order sent.
 */
fun KafkaProbe.sendCanaryEvent(
    event: CanaryEvent,
    eventId: UUID,
    author: Long,
): RecordMetadata =
    send(
        Topics.CANARY_EVENTS,
        event.toByteArray(),
        Snowflake(author).toEventKey(),
        headers =
            mapOf(
                EventHeaders.EVENT_ID to EventHeaders.encodeEventId(eventId),
                EventHeaders.OCCURRED_AT to EventHeaders.encodeOccurredAt(Instant.now()),
            ),
    ).get(SEND_TIMEOUT_SECONDS, TimeUnit.SECONDS)

/** Runs [block] with commands on a connection of its own to the shared Redis, closed with its client afterwards. */
inline fun <A> withRedis(block: (RedisCommands<String, String>) -> A): A =
    RedisClient.create(TestInfra.endpoints.redisUrl()).use { client -> client.connect().use { connection -> block(connection.sync()) } }

/** The members of user [userId]'s route set: the gateway nodes, as `slot:epoch`, that hold a session of the user. */
fun RedisCommands<String, String>.routeOf(userId: Long): Set<String> = smembers(RegistryKeys.userRoute(Snowflake(userId)))
