package org.voidchat.common.events

import arrow.core.Either
import arrow.core.raise.either
import arrow.core.raise.ensure
import org.voidchat.protocol.Snowflake
import java.util.UUID

/** Why bytes are not an event id. */
sealed interface EventIdError {
    /** An event id is 16 bytes; these were [size]. */
    data class WrongLength(
        val size: Int,
    ) : EventIdError
}

/** The record key of an id: its 8 bytes, most significant first. Every topic keyed by an id writes it this way. */
fun Snowflake.toEventKey(): ByteArray = value.toBigEndianBytes()

/** [this] event id as 16 bytes, most significant first: the form `InboxRecord.event_id` carries. */
fun UUID.toBytes(): ByteArray = mostSignificantBits.toBigEndianBytes() + leastSignificantBits.toBigEndianBytes()

/** The event id in [bytes], as [toBytes] writes it. */
fun eventIdOf(bytes: ByteArray): Either<EventIdError, UUID> =
    either {
        ensure(bytes.size == UUID_BYTES) { EventIdError.WrongLength(bytes.size) }
        UUID(bytes.bigEndianLong(0), bytes.bigEndianLong(Long.SIZE_BYTES))
    }

private const val UUID_BYTES = 2 * Long.SIZE_BYTES

private fun Long.toBigEndianBytes(): ByteArray =
    ByteArray(Long.SIZE_BYTES) { i -> (this ushr (Byte.SIZE_BITS * (Long.SIZE_BYTES - 1 - i))).toByte() }

private fun ByteArray.bigEndianLong(from: Int): Long =
    (from until from + Long.SIZE_BYTES).fold(0L) { acc, i -> (acc shl Byte.SIZE_BITS) or (this[i].toLong() and BYTE_MASK) }

private const val BYTE_MASK = 0xFFL
