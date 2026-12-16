package org.voidchat.fanout

import arrow.core.Either
import arrow.core.left
import arrow.core.raise.either
import arrow.core.right
import com.google.protobuf.ByteString
import org.voidchat.common.events.Topics
import org.voidchat.common.events.toBytes
import org.voidchat.common.kafka.EventHandler
import org.voidchat.common.kafka.Rejected
import org.voidchat.proto.canary.v1.CanaryEvent
import org.voidchat.proto.canary.v1.Pinged
import org.voidchat.proto.gateway.v1.AudienceKt
import org.voidchat.proto.gateway.v1.InboxRecord
import org.voidchat.proto.gateway.v1.Kind
import org.voidchat.proto.gateway.v1.audience
import org.voidchat.proto.gateway.v1.inboxRecord
import org.voidchat.protocol.ProtocolJson
import org.voidchat.protocol.Snowflake
import org.voidchat.protocol.canary.CanaryPingDto
import org.voidchat.protocol.gateway.DispatchTypes
import org.voidchat.protocol.mappers.toDto
import java.util.UUID

/**
 * fanout's handler of [Topics.CANARY_EVENTS]. Each event is rendered once ([toInbox]) and written to every live
 * gateway node with a session in its audience; with no such node nothing is written and the event is done. An event
 * with nothing set goes to the dead letters, as does a record that does not decode. A Redis or Kafka failure throws,
 * and the chassis delivers the event again until it goes through, so no event is skipped.
 */
fun canaryEvents(
    router: Router,
    inbox: Inbox,
): EventHandler<CanaryEvent> =
    EventHandler(Topics.CANARY_EVENTS, CanaryEvent.parser()) { event ->
        either {
            val record = event.value.toInbox(event.eventId).bind()
            // Step 0 has user audiences only; guild and channel audiences come with VOID-028.
            val users = record.audience.users.userIdsList
            inbox.write(record, router.nodesForUsers(users.map(::Snowflake)))
        }
    }

/**
 * The inbox record of this canary event, whose id is [eventId]: a ping goes as `CANARY_PING` state to the sessions
 * of its author, with its client JSON. An event with no case set (an empty message, or a case newer than this build)
 * is [Rejected].
 */
fun CanaryEvent.toInbox(eventId: UUID): Either<Rejected, InboxRecord> =
    when (eventCase) {
        CanaryEvent.EventCase.PINGED -> pinged.toInbox(eventId).right()
        CanaryEvent.EventCase.EVENT_NOT_SET, null -> Rejected("The canary event has no event set").left()
    }

private fun Pinged.toInbox(eventId: UUID): InboxRecord {
    val id = ByteString.copyFrom(eventId.toBytes())
    val payload = ByteString.copyFromUtf8(ProtocolJson.encodeToString(CanaryPingDto.serializer(), toDto()))
    val author = userId
    return inboxRecord {
        this.eventId = id
        type = DispatchTypes.CANARY_PING
        json = payload
        audience = audience { users = AudienceKt.users { userIds += author } }
        kind = Kind.KIND_STATE
    }
}
