package org.voidchat.common.kafka

import arrow.core.Either
import arrow.core.raise.either
import arrow.core.raise.ensureNotNull
import com.google.protobuf.Parser
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.voidchat.common.events.EventHeaders
import org.voidchat.common.events.HeaderError
import java.time.Instant
import java.util.UUID

/**
 * A record as the consumer chassis reads it: key and value are bytes, the value a protobuf wrapper message. Either
 * may be null on the wire, whatever the record's declared types.
 */
typealias EventRecord = ConsumerRecord<out ByteArray?, out ByteArray?>

/**
 * An event as a handler receives it: the topic's wrapper message [value], decoded, with the [eventId] and [occurredAt]
 * headers, and the place the record was read from.
 */
data class ConsumedEvent<out T>(
    val eventId: UUID,
    val occurredAt: Instant,
    val key: ByteArray?,
    val value: T,
    val topic: String,
    val partition: Int,
    val offset: Long,
) {
    // The key is an array, so equality compares its content rather than its identity.
    override fun equals(other: Any?): Boolean =
        other is ConsumedEvent<*> &&
            eventId == other.eventId &&
            occurredAt == other.occurredAt &&
            key.contentEquals(other.key) &&
            value == other.value &&
            topic == other.topic &&
            partition == other.partition &&
            offset == other.offset

    override fun hashCode(): Int = listOf(eventId, occurredAt, key.contentHashCode(), value, topic, partition, offset).hashCode()
}

/** Why a record goes to the dead-letter topic instead of being applied. Retrying would not change the outcome. */
sealed interface DeadLetterReason {
    /** Short, for metrics: `undecodable` or `rejected`. */
    val kind: String

    /** What went wrong, for people reading the dead-letter topic. */
    val description: String
}

/**
 * A handler's refusal of a well-formed event that it can never apply: it fails validation, or contradicts what the
 * service knows. The record goes to the dead-letter topic with [reason].
 */
data class Rejected(
    val reason: String,
) : DeadLetterReason {
    override val kind: String get() = KIND
    override val description: String get() = "Rejected: $reason"

    companion object {
        const val KIND = "rejected"
    }
}

/** Why a record could not be decoded into a [ConsumedEvent]. */
sealed interface DecodeFailure : DeadLetterReason {
    override val kind: String get() = KIND

    /** The event-id or occurred-at header is missing or malformed. */
    data class BadHeader(
        val error: HeaderError,
    ) : DecodeFailure {
        override val description: String
            get() =
                when (error) {
                    is HeaderError.Missing -> "Missing header ${error.header}"
                    is HeaderError.Malformed -> "Malformed header ${error.header}: '${error.value}'"
                }
    }

    /** The record has no value (a tombstone); every event carries one. */
    data object MissingValue : DecodeFailure {
        override val description: String get() = "The record has no value"
    }

    /** The value is not the topic's wrapper message. */
    data class BadValue(
        val cause: Throwable,
    ) : DecodeFailure {
        override val description: String get() = "The value is not the topic's message: ${cause.message}"
    }

    companion object {
        const val KIND = "undecodable"
    }
}

/**
 * Decodes [record] with the topic's wrapper message [parser] and the event headers, or says why it cannot be: the
 * first problem found, headers before the value.
 */
fun <T> decodeEvent(
    record: EventRecord,
    parser: Parser<T>,
): Either<DecodeFailure, ConsumedEvent<T>> =
    either {
        val eventId = EventHeaders.decodeEventId(record.header(EventHeaders.EVENT_ID)).mapLeft(DecodeFailure::BadHeader).bind()
        val occurredAt =
            EventHeaders.decodeOccurredAt(record.header(EventHeaders.OCCURRED_AT)).mapLeft(DecodeFailure::BadHeader).bind()
        val bytes = ensureNotNull(record.value()) { DecodeFailure.MissingValue }
        // A parser throws InvalidProtocolBufferException on bad bytes; anything else it throws means the same here.
        val value = Either.catch { parser.parseFrom(bytes) }.mapLeft(DecodeFailure::BadValue).bind()
        ConsumedEvent(eventId, occurredAt, record.key(), value, record.topic(), record.partition(), record.offset())
    }

private fun EventRecord.header(name: String): ByteArray? = headers().lastHeader(name)?.value()
