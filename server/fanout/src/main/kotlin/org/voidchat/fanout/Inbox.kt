package org.voidchat.fanout

import kotlinx.coroutines.future.await
import org.apache.kafka.clients.producer.Producer
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.clients.producer.RecordMetadata
import org.voidchat.common.events.Topics
import org.voidchat.common.redis.NodeRef
import org.voidchat.proto.gateway.v1.InboxRecord
import java.time.Duration
import java.util.concurrent.CompletableFuture

/**
 * The gateway nodes' inboxes: [Topics.GATEWAY_INBOX], one partition per node, written through [producer]. The producer
 * must wait for every replica (acks=all) and be idempotent, so that its own retries neither lose nor duplicate a
 * record. Closing the inbox closes the producer.
 */
class Inbox(
    private val producer: Producer<ByteArray?, ByteArray>,
    private val telemetry: FanoutTelemetry,
) : AutoCloseable {
    /**
     * Writes [record] to the partition of each of [nodes], which is the node's slot, without a key, and returns once
     * Kafka has acknowledged every write. A failed write throws, so the event is handled again: the nodes already
     * written then get the record twice, and drop the second by its event id. The writes are one span
     * ([FanoutTelemetry.publishing]), and each record carries its traceparent, so delivery on the nodes continues the
     * event's trace.
     */
    suspend fun write(
        record: InboxRecord,
        nodes: Set<NodeRef>,
    ) {
        val value = record.toByteArray()
        telemetry.publishing { headers ->
            // Every send is under way before the first acknowledgement is awaited.
            nodes
                .map { node ->
                    producer.sendAcknowledged(
                        ProducerRecord<ByteArray?, ByteArray>(Topics.GATEWAY_INBOX, node.slot, null, null, value, headers),
                    )
                }.forEach { acknowledged ->
                    acknowledged.await()
                    telemetry.written(record.type)
                }
        }
    }

    /** Closes the producer, waiting a bounded time for sends still under way, so a broker that is gone cannot hold up shutdown. */
    override fun close() = producer.close(CLOSE_TIMEOUT)

    private companion object {
        val CLOSE_TIMEOUT: Duration = Duration.ofSeconds(10)
    }
}

/** Sends [record], with a future that completes when Kafka acknowledges it, or fails with the reason it did not. */
private fun <K, V> Producer<K, V>.sendAcknowledged(record: ProducerRecord<K, V>): CompletableFuture<RecordMetadata> {
    val acknowledged = CompletableFuture<RecordMetadata>()
    send(record) { metadata, error ->
        if (error == null) acknowledged.complete(metadata) else acknowledged.completeExceptionally(error)
    }
    return acknowledged
}
