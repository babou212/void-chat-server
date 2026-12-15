package org.voidchat.common.testing

import org.apache.kafka.clients.admin.Admin
import org.apache.kafka.clients.admin.AdminClientConfig
import org.apache.kafka.clients.admin.NewTopic
import org.apache.kafka.clients.admin.OffsetSpec
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.clients.producer.RecordMetadata
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.header.internals.RecordHeader
import org.apache.kafka.common.serialization.ByteArrayDeserializer
import org.apache.kafka.common.serialization.ByteArraySerializer
import java.util.concurrent.CompletableFuture
import java.util.concurrent.TimeUnit
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds
import kotlin.time.TimeSource
import kotlin.time.toJavaDuration

typealias ProbeRecord = ConsumerRecord<ByteArray?, ByteArray?>

/**
 * Raw Kafka access for tests: create topics, send records, and read back what a topic holds. Values are bytes,
 * since payloads are protobuf. Close it when done.
 */
class KafkaProbe(
    bootstrapServers: String = TestInfra.kafka.bootstrapServers,
) : AutoCloseable {
    private val admin = Admin.create(mapOf(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG to bootstrapServers))

    private val producer =
        KafkaProducer(
            mapOf<String, Any>(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG to bootstrapServers,
                ProducerConfig.ACKS_CONFIG to "all",
                ProducerConfig.LINGER_MS_CONFIG to 0,
                // A missing topic fails the send in 10 s instead of the default minute.
                ProducerConfig.MAX_BLOCK_MS_CONFIG to 10_000,
            ),
            ByteArraySerializer(),
            ByteArraySerializer(),
        )

    private val consumerConfig =
        mapOf<String, Any>(
            ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG to bootstrapServers,
            ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG to false,
        )

    /**
     * Creates [topic] and returns once the broker leads every partition. The admin call returns when the controller has
     * recorded the topic, but under load the broker can take seconds more to lead a new partition, and sends in that
     * window fail with NOT_LEADER_OR_FOLLOWER. Asking each partition's leader for its end offset waits that out without
     * writing anything, because the admin client retries that error.
     */
    fun createTopic(
        topic: String,
        partitions: Int = 1,
    ) {
        admin.createTopics(listOf(NewTopic(topic, partitions, 1.toShort()))).all().get(30, TimeUnit.SECONDS)
        admin
            .listOffsets((0 until partitions).associate { TopicPartition(topic, it) to OffsetSpec.latest() })
            .all()
            .get(30, TimeUnit.SECONDS)
    }

    /**
     * Sends one record, to [partition] if given or else by [key]. The future completes when the broker acknowledges
     * it, so a test can tell a send that is stuck from one that failed.
     */
    fun send(
        topic: String,
        value: ByteArray,
        key: ByteArray? = null,
        partition: Int? = null,
        headers: Map<String, ByteArray> = emptyMap(),
    ): CompletableFuture<RecordMetadata> {
        val record =
            ProducerRecord(topic, partition, key, value, headers.map { (name, bytes) -> RecordHeader(name, bytes) })
        val acknowledged = CompletableFuture<RecordMetadata>()
        producer.send(record) { metadata, error ->
            if (error == null) acknowledged.complete(metadata) else acknowledged.completeExceptionally(error)
        }
        return acknowledged
    }

    /**
     * Everything in [topic], from the start of every partition, read until [atLeast] records have arrived or
     * [timeout] has passed, whichever comes first. Without [atLeast] it reads for the whole timeout. The timeout
     * covers looking up the topic too.
     */
    fun collect(
        topic: String,
        timeout: Duration = 10.seconds,
        atLeast: Int = Int.MAX_VALUE,
    ): List<ProbeRecord> =
        KafkaConsumer(consumerConfig, ByteArrayDeserializer(), ByteArrayDeserializer()).use { consumer ->
            val deadline = TimeSource.Monotonic.markNow() + timeout
            // A mark in the future: minus its elapsed time is the time left.
            val metadataTimeout = (-deadline.elapsedNow()).coerceAtLeast(Duration.ZERO)
            val partitions =
                consumer
                    .partitionsFor(topic, metadataTimeout.toJavaDuration())
                    .map { TopicPartition(topic, it.partition()) }
            check(partitions.isNotEmpty()) { "Topic '$topic' does not exist" }
            consumer.assign(partitions)
            consumer.seekToBeginning(partitions)
            generateSequence { consumer.poll(POLL_INTERVAL.toJavaDuration()).toList() }
                .runningFold(emptyList<ProbeRecord>()) { received, batch -> received + batch }
                .first { received -> received.size >= atLeast || deadline.hasPassedNow() }
        }

    // `use` closes admin even when closing the producer throws.
    override fun close() = admin.use { producer.close() }

    private companion object {
        val POLL_INTERVAL = 100.milliseconds
    }
}
