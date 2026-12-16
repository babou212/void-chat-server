package org.voidchat.fanout

import arrow.core.left
import org.voidchat.common.events.eventIdOf
import org.voidchat.common.kafka.Rejected
import org.voidchat.proto.canary.v1.CanaryEvent
import org.voidchat.proto.gateway.v1.Audience
import org.voidchat.proto.gateway.v1.Kind
import org.voidchat.protocol.gateway.DispatchTypes
import java.util.UUID
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNotNull

class CanaryInboxTest {
    private val eventId = UUID.fromString("019b2a5e-7c00-7abc-8def-0123456789ab")

    @Test
    fun `a ping becomes CANARY_PING state for the sessions of its author, with its client JSON`() {
        val record = assertNotNull(ping(id = 4_194_305, author = 42).toInbox(eventId).getOrNull())

        assertEquals(DispatchTypes.CANARY_PING, record.type)
        assertEquals(Kind.KIND_STATE, record.kind)
        assertEquals(Audience.ToCase.USERS, record.audience.toCase)
        assertEquals(listOf(42L), record.audience.users.userIdsList)
        assertFalse(record.hasMentions())
        // Snake case and ids as strings; 4194305 is the first id of the second millisecond after the id epoch.
        assertEquals(
            """{"id":"4194305","user_id":"42","text":"ping 4194305","created_at":"2026-01-01T00:00:00.001Z"}""",
            record.json.toStringUtf8(),
        )
    }

    @Test
    fun `the record carries the event id as its 16 bytes`() {
        val record = assertNotNull(ping(id = 1, author = 2).toInbox(eventId).getOrNull())

        assertEquals(16, record.eventId.size())
        assertEquals(eventId, eventIdOf(record.eventId.toByteArray()).getOrNull())
    }

    @Test
    fun `an event with nothing set is rejected`() {
        assertEquals(Rejected("The canary event has no event set").left(), CanaryEvent.getDefaultInstance().toInbox(eventId))
    }
}
