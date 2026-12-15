package org.voidchat.common.events

import arrow.core.Either
import arrow.core.left
import arrow.core.raise.either
import arrow.core.raise.ensureNotNull
import java.time.Instant
import java.util.UUID

/** Why an event header could not be read. */
sealed interface HeaderError {
    val header: String

    /** The record does not carry [header]. */
    data class Missing(
        override val header: String,
    ) : HeaderError

    /** [header] is there, but [value] is not what it should hold. */
    data class Malformed(
        override val header: String,
        val value: String,
    ) : HeaderError
}

/**
 * The headers every event record carries. The outbox relay sets them; consumers read them.
 *
 * - [EVENT_ID]: the event's version-7 UUID, which consumers use to drop an event they have already applied.
 * - [OCCURRED_AT]: when the change the event describes happened.
 *
 * Values are UTF-8 text: the UUID in its canonical form, the instant in ISO-8601 (UTC). Decoding takes the raw
 * header value, null when the header is absent.
 */
object EventHeaders {
    const val EVENT_ID = "event-id"
    const val OCCURRED_AT = "occurred-at"

    fun encodeEventId(eventId: UUID): ByteArray = eventId.toString().encodeToByteArray()

    fun encodeOccurredAt(occurredAt: Instant): ByteArray = occurredAt.toString().encodeToByteArray()

    fun decodeEventId(value: ByteArray?): Either<HeaderError, UUID> =
        either {
            val text = text(EVENT_ID, value).bind()
            val parsed = Either.catch { UUID.fromString(text) }.getOrNull()
            // UUID.fromString also accepts shortened groups such as "1-2-3-4-5"; only the canonical form is valid.
            ensureNotNull(parsed?.takeIf { it.toString() == text.lowercase() }) { HeaderError.Malformed(EVENT_ID, text) }
        }

    fun decodeOccurredAt(value: ByteArray?): Either<HeaderError, Instant> =
        either {
            val text = text(OCCURRED_AT, value).bind()
            Either.catch { Instant.parse(text) }.mapLeft { HeaderError.Malformed(OCCURRED_AT, text) }.bind()
        }

    private fun text(
        header: String,
        value: ByteArray?,
    ): Either<HeaderError, String> =
        when (value) {
            null -> HeaderError.Missing(header).left()
            else ->
                Either
                    .catch { value.decodeToString(throwOnInvalidSequence = true) }
                    .mapLeft { HeaderError.Malformed(header, value.decodeToString()) }
        }
}
