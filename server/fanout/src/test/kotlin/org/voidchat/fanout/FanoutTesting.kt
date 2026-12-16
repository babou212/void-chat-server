package org.voidchat.fanout

import arrow.core.Either
import arrow.core.getOrElse
import io.lettuce.core.RedisClient
import io.lettuce.core.api.StatefulRedisConnection
import io.lettuce.core.api.sync.RedisCommands
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.clients.producer.RecordMetadata
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.errors.TopicExistsException
import org.apache.kafka.common.serialization.ByteArrayDeserializer
import org.voidchat.common.events.EventHeaders
import org.voidchat.common.events.Topics
import org.voidchat.common.events.eventIdOf
import org.voidchat.common.redis.NodeRef
import org.voidchat.common.redis.RegistryKeys
import org.voidchat.common.testing.KafkaProbe
import org.voidchat.common.testing.ProbeRecord
import org.voidchat.common.testing.TestInfra
import org.voidchat.common.testing.TestIssuer
import org.voidchat.common.testing.redisUrl
import org.voidchat.proto.canary.v1.CanaryEvent
import org.voidchat.proto.canary.v1.canaryEvent
import org.voidchat.proto.canary.v1.pinged
import org.voidchat.proto.gateway.v1.InboxRecord
import org.voidchat.protocol.ProtocolJson
import org.voidchat.protocol.Snowflake
import org.voidchat.protocol.canary.CanaryPingDto
import java.time.Duration
import java.time.Instant
import java.util.UUID
import java.util.concurrent.ExecutionException
import java.util.concurrent.TimeUnit

/** canary.events as the canary service declares it (VOID-012). */
const val CANARY_PARTITIONS = 12

/**
 * The Spring properties of fanout under test: the shared Kafka and the state role of the shared Redis, and the test
 * issuer. A Redis command times out after a second, so a paused Redis fails the handler quickly. There is no
 * database, so no Postgres properties.
 */
fun fanoutTestProperties(): Map<String, String> =
    mapOf(
        "spring.kafka.bootstrap-servers" to TestInfra.endpoints.kafkaBootstrapServers,
        "voidchat.redis.state.url" to "${TestInfra.endpoints.redisUrl()}?timeout=1s",
    ) + TestIssuer.shared.properties()

/** Creates [topic] with [partitions] unless it exists already. */
fun KafkaProbe.createTopicIfMissing(
    topic: String,
    partitions: Int,
) = Either
    .catchOrThrow<ExecutionException, Unit> { createTopic(topic, partitions) }
    .getOrElse { error -> if (error.cause !is TopicExistsException) throw error }

/** A ping [id] by [author], as the canary service publishes it. */
fun ping(
    id: Long,
    author: Long,
): CanaryEvent =
    canaryEvent {
        pinged =
            pinged {
                this.id = id
                userId = author
                text = "ping $id"
            }
    }

/**
 * Sends [value] to canary.events under [key] with the headers of event [eventId], and waits for the broker's
 * acknowledgement. Records sent under one key are on one partition, so fanout handles them in the order sent.
 */
fun KafkaProbe.sendCanary(
    value: ByteArray,
    eventId: UUID,
    key: ByteArray,
): RecordMetadata =
    send(
        Topics.CANARY_EVENTS,
        value,
        key,
        headers =
            mapOf(
                EventHeaders.EVENT_ID to EventHeaders.encodeEventId(eventId),
                EventHeaders.OCCURRED_AT to EventHeaders.encodeOccurredAt(Instant.now()),
            ),
    ).get(SEND_TIMEOUT_SECONDS, TimeUnit.SECONDS)

private const val SEND_TIMEOUT_SECONDS = 10L

/** An inbox record as a gateway node reads it: the [partition] it was written to (the node's slot), and the [record]. */
data class Delivery(
    val partition: Int,
    val record: InboxRecord,
) {
    val eventId: UUID? get() = eventIdOf(record.eventId.toByteArray()).getOrNull()

    /** The ping in the record's client JSON. */
    fun ping(): CanaryPingDto = ProtocolJson.decodeFromString(CanaryPingDto.serializer(), record.json.toStringUtf8())
}

/** What gateway.inbox holds now, on [partitions] (all of them when null). */
fun deliveries(partitions: Set<Int>? = null): List<Delivery> =
    readToEnd(Topics.GATEWAY_INBOX, partitions).map { Delivery(it.partition(), InboxRecord.parseFrom(checkNotNull(it.value()))) }

/** What gateway.inbox holds now for event [eventId], on any partition. */
fun deliveriesOf(eventId: UUID): List<Delivery> = deliveries().filter { it.eventId == eventId }

/**
 * What [topic] holds now on [partitions] (all of them when null): read from the start of each partition up to its end
 * offset at the time of the call. Unlike KafkaProbe.collect, it returns as soon as it has read that far, so a test
 * can tell "nothing was written" without waiting out a timeout.
 */
fun readToEnd(
    topic: String,
    partitions: Set<Int>? = null,
): List<ProbeRecord> =
    KafkaConsumer(
        mapOf<String, Any>(
            ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG to TestInfra.kafka.bootstrapServers,
            ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG to false,
        ),
        ByteArrayDeserializer(),
        ByteArrayDeserializer(),
    ).use { consumer ->
        val assigned =
            consumer
                .partitionsFor(topic, Duration.ofSeconds(10))
                .map { it.partition() }
                .filter { partitions == null || it in partitions }
                .map { TopicPartition(topic, it) }
        consumer.assign(assigned)
        consumer.seekToBeginning(assigned)
        val end = consumer.endOffsets(assigned)
        checkNotNull(
            generateSequence { consumer.poll(Duration.ofMillis(100)).toList() }
                .runningFold(emptyList<ProbeRecord>()) { read, batch -> read + batch }
                .take(MAX_POLLS)
                .firstOrNull { assigned.all { partition -> consumer.position(partition) >= end.getValue(partition) } },
        ) { "Could not read $topic to its end offsets $end" }
    }

private const val MAX_POLLS = 100

/** Runs [block] with a connection of its own to the shared Redis, closed with its client afterwards. */
inline fun <A> withRedis(block: (StatefulRedisConnection<String, String>) -> A): A =
    RedisClient.create(TestInfra.endpoints.redisUrl()).use { client -> client.connect().use(block) }

/** Makes [node] the holder of its slot: `gw:slot:{slot}` holds its epoch, with no expiry. */
fun RedisCommands<String, String>.holdSlot(node: NodeRef): String = set(RegistryKeys.gatewaySlot(node.slot), node.epoch.toString())

/** Adds [members] to the route set of [user], as gateway nodes do when a session of the user appears on them. */
fun RedisCommands<String, String>.addRoute(
    user: Long,
    vararg members: String,
): Long = sadd(RegistryKeys.userRoute(Snowflake(user)), *members)

/** The members of the route set of [user]. */
fun RedisCommands<String, String>.route(user: Long): Set<String> = smembers(RegistryKeys.userRoute(Snowflake(user)))
