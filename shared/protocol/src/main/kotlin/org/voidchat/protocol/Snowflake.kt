package org.voidchat.protocol

import kotlinx.serialization.KSerializer
import kotlinx.serialization.Serializable
import kotlinx.serialization.SerializationException
import kotlinx.serialization.descriptors.PrimitiveKind
import kotlinx.serialization.descriptors.PrimitiveSerialDescriptor
import kotlinx.serialization.descriptors.SerialDescriptor
import kotlinx.serialization.encoding.Decoder
import kotlinx.serialization.encoding.Encoder
import kotlin.jvm.JvmInline
import kotlin.time.Instant

/**
 * A 64-bit, time-ordered id. From the top: 41 bits of milliseconds since [EPOCH_MS], 10 bits of worker number and
 * 12 bits of sequence, so ids are positive and sort by creation time. In JSON it is a decimal string, because
 * JavaScript-based tooling cannot hold a 64-bit integer exactly.
 */
@Serializable(with = SnowflakeSerializer::class)
@JvmInline
value class Snowflake(
    val value: Long,
) {
    companion object {
        /** 2026-01-01T00:00:00Z in milliseconds since the Unix epoch: the time an id's timestamp counts from. */
        const val EPOCH_MS: Long = 1_767_225_600_000L

        const val TIMESTAMP_BITS: Int = 41
        const val WORKER_BITS: Int = 10
        const val SEQUENCE_BITS: Int = 12

        const val MAX_SINCE_EPOCH_MS: Long = (1L shl TIMESTAMP_BITS) - 1
        const val MAX_WORKER: Int = (1 shl WORKER_BITS) - 1
        const val MAX_SEQUENCE: Int = (1 shl SEQUENCE_BITS) - 1

        private const val WORKER_SHIFT = SEQUENCE_BITS
        private const val TIMESTAMP_SHIFT = WORKER_BITS + SEQUENCE_BITS

        /**
         * The id made of [sinceEpochMs] milliseconds after [EPOCH_MS], [worker] and [sequence]. An argument out of
         * its range is a bug in the caller, so it throws [IllegalArgumentException].
         */
        fun compose(
            sinceEpochMs: Long,
            worker: Int,
            sequence: Int,
        ): Snowflake {
            require(sinceEpochMs in 0..MAX_SINCE_EPOCH_MS) { "sinceEpochMs must be in 0..$MAX_SINCE_EPOCH_MS, was $sinceEpochMs" }
            require(worker in 0..MAX_WORKER) { "worker must be in 0..$MAX_WORKER, was $worker" }
            require(sequence in 0..MAX_SEQUENCE) { "sequence must be in 0..$MAX_SEQUENCE, was $sequence" }
            return Snowflake((sinceEpochMs shl TIMESTAMP_SHIFT) or (worker.toLong() shl WORKER_SHIFT) or sequence.toLong())
        }

        /** When [id] was made, to the millisecond. */
        fun timestampOf(id: Snowflake): Instant = Instant.fromEpochMilliseconds(EPOCH_MS + (id.value ushr TIMESTAMP_SHIFT))

        /** The worker number that made [id]. */
        fun workerOf(id: Snowflake): Int = ((id.value ushr WORKER_SHIFT) and MAX_WORKER.toLong()).toInt()

        /** The position of [id] among the ids its worker made in the same millisecond. */
        fun sequenceOf(id: Snowflake): Int = (id.value and MAX_SEQUENCE.toLong()).toInt()
    }
}

/** Writes a [Snowflake] as a decimal string and reads one back; anything else is a serialization error. */
object SnowflakeSerializer : KSerializer<Snowflake> {
    override val descriptor: SerialDescriptor = PrimitiveSerialDescriptor("org.voidchat.protocol.Snowflake", PrimitiveKind.STRING)

    override fun serialize(
        encoder: Encoder,
        value: Snowflake,
    ) = encoder.encodeString(value.value.toString())

    override fun deserialize(decoder: Decoder): Snowflake {
        val text = decoder.decodeString()
        return parseSnowflake(text) ?: throw SerializationException("A snowflake is a string of decimal digits")
    }
}

/** [text] as a [Snowflake] if it is only decimal digits that fit in a non-negative Long, otherwise null. */
private fun parseSnowflake(text: String): Snowflake? =
    text
        .takeIf { it.isNotEmpty() && it.all { char -> char in '0'..'9' } }
        ?.toLongOrNull()
        ?.let(::Snowflake)
