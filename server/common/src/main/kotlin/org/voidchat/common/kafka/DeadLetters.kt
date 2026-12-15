package org.voidchat.common.kafka

import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.header.internals.RecordHeader
import org.apache.kafka.common.header.internals.RecordHeaders
import org.apache.kafka.common.serialization.ByteArraySerializer
import org.springframework.kafka.core.KafkaOperations
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer
import org.springframework.kafka.support.KafkaHeaders

/** The dead-letter topic of [consumer] for [topic]: `<topic>.<consumer>.dlq`. */
fun deadLetterTopic(
    topic: String,
    consumer: String,
): String = "$topic.$consumer.dlq"

/**
 * Carries a [DeadLetterReason] into Spring Kafka's DeadLetterPublishingRecoverer, which writes the class and message
 * of the exception it is given into the dead-letter record's headers (`kafka_dlt-exception-fqcn`,
 * `kafka_dlt-exception-message`, and `kafka_dlt-exception-cause-fqcn` when there is a cause). Never thrown.
 */
sealed class DeadLetterException(
    reason: DeadLetterReason,
    cause: Throwable?,
) : RuntimeException(reason.description, cause, false, false)

/** The record could not be decoded; [failure] says why. */
class UndecodableRecordException(
    val failure: DecodeFailure,
) : DeadLetterException(failure, (failure as? DecodeFailure.BadValue)?.cause)

/** The handler rejected the event; [rejection] says why. */
class RejectedRecordException(
    val rejection: Rejected,
) : DeadLetterException(rejection, null)

fun DeadLetterReason.toException(): DeadLetterException =
    when (this) {
        is DecodeFailure -> UndecodableRecordException(this)
        is Rejected -> RejectedRecordException(this)
    }

/**
 * Publishes a record to [consumer]'s dead-letter topic for the record's topic, as it was (key, value and headers),
 * with Spring Kafka's headers added: the exception's class and message, and the original topic, partition, offset,
 * timestamp and consumer group (`kafka_dlt-original-*`). Kafka picks the partition. The publication waits for the
 * broker's acknowledgement and throws if there is none, which the listener treats as a transient failure.
 */
fun deadLetterRecoverer(
    template: KafkaOperations<ByteArray, ByteArray>,
    consumer: String,
): DeadLetterPublishingRecoverer =
    // A negative partition leaves the choice to the producer.
    DeadLetterPublishingRecoverer(template) { record, _ -> TopicPartition(deadLetterTopic(record.topic(), consumer), -1) }.apply {
        // Spring Kafka adds the group header only for a listener's own exception; these come from the chassis.
        addHeadersFunction { _, _ ->
            RecordHeaders(listOf(RecordHeader(KafkaHeaders.DLT_ORIGINAL_CONSUMER_GROUP, consumer.encodeToByteArray())))
        }
    }

/**
 * The dead-letter producer's settings over [base]: every replica acknowledges, the producer is idempotent, nothing
 * waits to fill a batch, and keys and values are bytes, as they were read.
 */
fun deadLetterProducerConfig(base: Map<String, Any>): Map<String, Any> =
    base +
        mapOf(
            ProducerConfig.ACKS_CONFIG to "all",
            ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG to true,
            ProducerConfig.LINGER_MS_CONFIG to 0,
            ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG to ByteArraySerializer::class.java,
            ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG to ByteArraySerializer::class.java,
        )
