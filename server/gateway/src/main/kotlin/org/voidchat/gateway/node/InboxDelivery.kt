package org.voidchat.gateway.node

import arrow.core.Either
import arrow.core.raise.either
import arrow.core.raise.ensure
import arrow.core.raise.ensureNotNull
import com.google.protobuf.InvalidProtocolBufferException
import org.voidchat.common.events.EventIdError
import org.voidchat.common.events.eventIdOf
import org.voidchat.common.observability.parseTraceParent
import org.voidchat.proto.gateway.v1.Audience
import org.voidchat.proto.gateway.v1.InboxRecord
import org.voidchat.protocol.Snowflake
import java.util.UUID

/** Who an inbox record is for, as far as this node delivers it. */
sealed interface Recipients {
    /** Every local session of these users. */
    data class Users(
        val userIds: List<Snowflake>,
    ) : Recipients

    /** A guild or a channel, or no audience at all: delivered by later tickets (VOID-029), ignored for now. */
    data object Other : Recipients
}

/**
 * An inbox record ready to deliver: [json] is decoded from UTF-8 once and shared by every session that gets it.
 * [traceParent] is the trace the record was written in, from its traceparent header, when it carried a valid one.
 */
data class InboxDelivery(
    val eventId: UUID,
    val type: String,
    val json: String,
    val recipients: Recipients,
    val traceParent: String? = null,
)

/** Why an inbox record cannot be delivered. With no consumer group there is no dead-letter topic: it is counted and skipped. */
sealed interface InboxRecordError {
    /** The Kafka record has no value. */
    data object NoValue : InboxRecordError

    /** The bytes are not an InboxRecord. */
    data class NotInboxRecord(
        val reason: String,
    ) : InboxRecordError

    /** The event id is not 16 bytes. */
    data class BadEventId(
        val error: EventIdError,
    ) : InboxRecordError

    /** The record names no event type. */
    data object MissingType : InboxRecordError

    /** The record carries no JSON. */
    data object MissingJson : InboxRecordError
}

/**
 * The delivery a Kafka record's value, [bytes], describes, or why there is none. A [traceParent] header that does not
 * parse is left out: the record is still delivered, in a trace of its own.
 */
fun inboxDeliveryOf(
    bytes: ByteArray?,
    traceParent: String? = null,
): Either<InboxRecordError, InboxDelivery> =
    either {
        val value = ensureNotNull(bytes) { InboxRecordError.NoValue }
        val record =
            Either
                .catchOrThrow<InvalidProtocolBufferException, InboxRecord> { InboxRecord.parseFrom(value) }
                .mapLeft { failure -> InboxRecordError.NotInboxRecord(failure.message ?: failure.javaClass.simpleName) }
                .bind()
        inboxDeliveryOf(record).bind().copy(traceParent = traceParent?.takeIf { parseTraceParent(it).isRight() })
    }

/** The delivery [record] describes, or why there is none. */
fun inboxDeliveryOf(record: InboxRecord): Either<InboxRecordError, InboxDelivery> =
    either {
        val eventId = eventIdOf(record.eventId.toByteArray()).mapLeft(InboxRecordError::BadEventId).bind()
        ensure(record.type.isNotBlank()) { InboxRecordError.MissingType }
        val json = record.json.toStringUtf8()
        ensure(json.isNotBlank()) { InboxRecordError.MissingJson }
        InboxDelivery(eventId, record.type, json, recipientsOf(record.audience))
    }

private fun recipientsOf(audience: Audience): Recipients =
    when (audience.toCase) {
        Audience.ToCase.USERS -> Recipients.Users(audience.users.userIdsList.map(::Snowflake))
        Audience.ToCase.GUILD, Audience.ToCase.CHANNEL, Audience.ToCase.TO_NOT_SET, null -> Recipients.Other
    }
