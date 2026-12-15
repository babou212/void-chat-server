package org.voidchat.common.kafka

import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.observation.DefaultMeterObservationHandler
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import io.micrometer.observation.ObservationRegistry
import org.apache.kafka.clients.admin.Admin
import org.apache.kafka.clients.admin.AdminClientConfig
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.clients.producer.RecordMetadata
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.serialization.ByteArrayDeserializer
import org.springframework.boot.SpringBootConfiguration
import org.springframework.boot.autoconfigure.EnableAutoConfiguration
import org.springframework.context.annotation.Bean
import org.springframework.r2dbc.core.DatabaseClient
import org.springframework.r2dbc.core.await
import org.springframework.r2dbc.core.awaitSingle
import org.voidchat.common.events.EventHeaders
import org.voidchat.common.testing.KafkaProbe
import org.voidchat.common.testing.ProbeRecord
import org.voidchat.common.testing.TestInfra
import org.voidchat.proto.canary.v1.CanaryEvent
import org.voidchat.proto.canary.v1.canaryEvent
import org.voidchat.proto.canary.v1.pinged
import java.io.IOException
import java.nio.ByteBuffer
import java.time.Duration
import java.time.Instant
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.TimeUnit

/**
 * The smallest service that consumes events: Boot's auto-configuration and server/common's, plus meter and
 * observation registries (actuator provides them in a service) so the tests can see the consumers' telemetry. Each
 * test class adds its handlers, and names the service with spring.application.name.
 */
@SpringBootConfiguration
@EnableAutoConfiguration
class ConsumerTestApplication {
    @Bean
    fun meterRegistry(): MeterRegistry = SimpleMeterRegistry()

    @Bean
    fun observationRegistry(meters: MeterRegistry): ObservationRegistry =
        ObservationRegistry.create().also { it.observationConfig().observationHandler(DefaultMeterObservationHandler(meters)) }
}

/** The consumer tests' own tables, with the common migrations; the outbox relay is not needed. */
const val CONSUMER_TEST_MIGRATIONS = "spring.flyway.locations=classpath:db/migration/consumer-test"
const val NO_OUTBOX_RELAY = "voidchat.outbox.enabled=false"

/** A topic no other test uses, created with one partition, for a test class's companion to hand its handler. */
fun newTopic(name: String): String = "$name-${UUID.randomUUID()}".also { topic -> KafkaProbe().use { it.createTopic(topic) } }

/** A canary event that carries [id], so a test can tell which record a delivery came from. */
fun ping(id: Long): CanaryEvent =
    canaryEvent {
        pinged =
            pinged {
                this.id = id
                userId = 7
                text = "ping $id"
            }
    }

/** The event-id and occurred-at headers every event record carries. */
fun eventHeaders(
    eventId: UUID = UUID.randomUUID(),
    occurredAt: Instant = Instant.parse("2026-12-15T12:00:00Z"),
): Map<String, ByteArray> =
    mapOf(
        EventHeaders.EVENT_ID to EventHeaders.encodeEventId(eventId),
        EventHeaders.OCCURRED_AT to EventHeaders.encodeOccurredAt(occurredAt),
    )

/** Sends [value] with [headers] to the only partition of [topic], and waits for the broker's acknowledgement. */
fun KafkaProbe.sendAcknowledged(
    topic: String,
    value: ByteArray,
    headers: Map<String, ByteArray> = eventHeaders(),
): RecordMetadata = send(topic, value, key = "key".encodeToByteArray(), headers = headers).get(10, TimeUnit.SECONDS)

fun ProbeRecord.text(header: String): String? = headers().lastHeader(header)?.value()?.decodeToString()

fun ProbeRecord.int(header: String): Int? = headers().lastHeader(header)?.value()?.let { ByteBuffer.wrap(it).int }

fun ProbeRecord.long(header: String): Long? = headers().lastHeader(header)?.value()?.let { ByteBuffer.wrap(it).long }

/**
 * Everything [topic] holds now: read from the start of each partition up to its end offset at the time of the call.
 * Unlike KafkaProbe.collect, it returns as soon as it has read that far.
 */
fun readToEnd(topic: String): List<ProbeRecord> =
    KafkaConsumer(
        mapOf<String, Any>(
            ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG to TestInfra.kafka.bootstrapServers,
            ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG to false,
        ),
        ByteArrayDeserializer(),
        ByteArrayDeserializer(),
    ).use { consumer ->
        val partitions = consumer.partitionsFor(topic, Duration.ofSeconds(10)).map { TopicPartition(topic, it.partition()) }
        consumer.assign(partitions)
        consumer.seekToBeginning(partitions)
        val end = consumer.endOffsets(partitions)
        checkNotNull(
            generateSequence { consumer.poll(Duration.ofMillis(100)).toList() }
                .runningFold(emptyList<ProbeRecord>()) { read, batch -> read + batch }
                .take(MAX_POLLS)
                .firstOrNull { partitions.all { partition -> consumer.position(partition) >= end.getValue(partition) } },
        ) { "Could not read $topic to its end offsets $end" }
    }

private const val MAX_POLLS = 100

/** The offset [group] has committed on [topic]'s first partition, null if none. */
fun committedOffset(
    group: String,
    topic: String,
): Long? =
    Admin.create(mapOf(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG to TestInfra.kafka.bootstrapServers)).use { admin ->
        admin
            .listConsumerGroupOffsets(group)
            .partitionsToOffsetAndMetadata()
            .get(10, TimeUnit.SECONDS)[TopicPartition(topic, 0)]
            ?.offset()
    }

/**
 * What a test handler saw, in order: every attempt at a ping, and the pings it applied. A test can also plan
 * transient failures: the next [failNext] attempts at a ping throw an IOException.
 */
class Deliveries {
    private val attempts = ConcurrentLinkedQueue<Long>()
    private val applied = ConcurrentLinkedQueue<Long>()
    private val failuresLeft = ConcurrentHashMap<Long, Int>()

    fun failNext(
        id: Long,
        times: Int,
    ) {
        failuresLeft[id] = times
    }

    /** Records an attempt at [id], and throws if a failure is planned for it. Called on the one consumer thread. */
    fun attempt(id: Long) {
        attempts.add(id)
        val left = failuresLeft.getOrDefault(id, 0)
        if (left > 0) {
            failuresLeft[id] = left - 1
            throw IOException("Transient failure of ping $id")
        }
    }

    fun applied(id: Long) {
        applied.add(id)
    }

    fun attempts(ids: LongRange): List<Long> = attempts.filter { it in ids }

    fun applied(ids: LongRange): List<Long> = applied.filter { it in ids }
}

suspend fun DatabaseClient.insertEffect(
    eventId: UUID,
    pingId: Long,
) = sql("INSERT INTO consumer_effect (event_id, ping_id) VALUES (:eventId, :pingId)")
    .bind("eventId", eventId)
    .bind("pingId", pingId)
    .await()

suspend fun DatabaseClient.effects(pingId: Long): Long =
    sql("SELECT count(*) AS n FROM consumer_effect WHERE ping_id = :pingId")
        .bind("pingId", pingId)
        .map { row -> checkNotNull(row.get("n", Long::class.javaObjectType)) }
        .awaitSingle()
