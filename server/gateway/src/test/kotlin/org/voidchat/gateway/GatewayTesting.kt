package org.voidchat.gateway

import arrow.core.getOrElse
import com.google.protobuf.ByteString
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.voidchat.common.events.Topics
import org.voidchat.common.events.toBytes
import org.voidchat.common.testing.KafkaProbe
import org.voidchat.common.testing.TestInfra
import org.voidchat.common.testing.TestIssuer
import org.voidchat.common.testing.eventually
import org.voidchat.common.testing.redisUrl
import org.voidchat.gateway.node.GatewayNode
import org.voidchat.gateway.session.SessionId
import org.voidchat.gateway.testing.TestGatewayClient
import org.voidchat.proto.gateway.v1.Audience
import org.voidchat.proto.gateway.v1.InboxRecord
import org.voidchat.proto.gateway.v1.Kind
import java.net.URI
import java.util.UUID
import java.util.concurrent.ThreadLocalRandom
import java.util.concurrent.TimeUnit
import kotlin.test.assertTrue
import kotlin.test.fail
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds

/**
 * The gateway on a random port, against the shared Kafka and Redis and trusting [TestIssuer.shared], with a short
 * slot lease (3 s, renewed every second). Test classes extend it to share one Spring context; a class that needs
 * other settings adds a [DynamicPropertySource] of its own with [registerGateway], which gives it its own context
 * and node.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
abstract class GatewayIntegrationTest {
    companion object {
        @DynamicPropertySource
        @JvmStatic
        fun infra(registry: DynamicPropertyRegistry) = registerGateway(registry)
    }
}

/** Points the gateway at the test infrastructure with short lease timings, plus [settings]. */
fun registerGateway(
    registry: DynamicPropertyRegistry,
    settings: Map<String, String> = emptyMap(),
) {
    val endpoints = TestInfra.endpoints
    val properties =
        mapOf(
            "spring.kafka.bootstrap-servers" to endpoints.kafkaBootstrapServers,
            "voidchat.redis.state.url" to endpoints.redisUrl(),
            "voidchat.gateway.lease-ttl" to "3s",
            "voidchat.gateway.lease-renew" to "1s",
        ) + TestIssuer.shared.properties() + settings
    properties.forEach { (name, value) -> registry.add(name) { value } }
}

fun gatewayUrl(port: Int): URI = URI("ws://localhost:$port/gateway")

/** A client connected to the gateway on [port]; fails the test if the handshake is refused. */
suspend fun connectClient(port: Int): TestGatewayClient =
    TestGatewayClient.connect(gatewayUrl(port)).getOrElse { refused -> fail("The gateway refused the handshake: $refused") }

/** A user id no other test uses: the containers, and so Redis, are shared by every test class in the JVM. */
fun newUserId(): Long = ThreadLocalRandom.current().nextLong(1, Long.MAX_VALUE)

fun tokenFor(userId: Long): String = TestIssuer.shared.token(userId)

/** An inbox record of [type] with [json] for the sessions of [userIds]. */
fun userRecord(
    userIds: List<Long>,
    json: String,
    type: String = TEST_EVENT,
    eventId: UUID = UUID.randomUUID(),
): ByteArray = record(eventId, type, json, Audience.newBuilder().setUsers(Audience.Users.newBuilder().addAllUserIds(userIds)).build())

/** An inbox record for every session in guild [guildId]. */
fun guildRecord(
    guildId: Long,
    json: String,
    type: String = TEST_EVENT,
    eventId: UUID = UUID.randomUUID(),
): ByteArray = record(eventId, type, json, Audience.newBuilder().setGuild(Audience.Guild.newBuilder().setGuildId(guildId)).build())

private fun record(
    eventId: UUID,
    type: String,
    json: String,
    audience: Audience,
): ByteArray =
    InboxRecord
        .newBuilder()
        .setEventId(ByteString.copyFrom(eventId.toBytes()))
        .setType(type)
        .setJson(ByteString.copyFromUtf8(json))
        .setAudience(audience)
        .setKind(Kind.KIND_STATE)
        .build()
        .toByteArray()

/** Writes [records], in order, to the inbox partition of the node's current slot, and waits for the broker to take them. */
fun GatewayNode.sendToInbox(records: List<ByteArray>) {
    val slot = checkNotNull(current()) { "The node holds no slot" }.slot
    KafkaProbe().use { probe ->
        records
            .map { record -> probe.send(Topics.GATEWAY_INBOX, record, partition = slot) }
            .forEach { sent -> sent.get(SEND_TIMEOUT_SECONDS, TimeUnit.SECONDS) }
    }
}

/** Waits until session [sessionId] has numbered [seq] frames: the records sent to it have all been delivered. */
suspend fun GatewayNode.awaitLastSeq(
    sessionId: String,
    seq: Long,
    timeout: Duration = 30.seconds,
) = assertTrue(
    eventually(timeout) { state().sessions[SessionId(sessionId)]?.lastSeq == seq },
    "Session $sessionId did not reach sequence $seq within $timeout: ${state().sessions[SessionId(sessionId)]?.lastSeq}",
)

const val TEST_EVENT = "TEST_EVENT"

private const val SEND_TIMEOUT_SECONDS = 30L
