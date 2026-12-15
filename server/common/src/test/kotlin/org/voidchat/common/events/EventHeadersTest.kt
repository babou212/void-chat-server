package org.voidchat.common.events

import arrow.core.left
import arrow.core.right
import java.time.Instant
import java.util.UUID
import kotlin.test.Test
import kotlin.test.assertEquals

class EventHeadersTest {
    private val eventId = UUID.fromString("0193b2a4-5c1e-7d2f-8a3b-4c5d6e7f8091")
    private val occurredAt = Instant.parse("2026-12-15T19:30:00.123456Z")

    @Test
    fun `an event id is its canonical text and reads back`() {
        val encoded = EventHeaders.encodeEventId(eventId)

        assertEquals("0193b2a4-5c1e-7d2f-8a3b-4c5d6e7f8091", encoded.decodeToString())
        assertEquals(eventId.right(), EventHeaders.decodeEventId(encoded))
        assertEquals(eventId.right(), EventHeaders.decodeEventId("0193B2A4-5C1E-7D2F-8A3B-4C5D6E7F8091".encodeToByteArray()))
    }

    @Test
    fun `an occurred-at instant is ISO-8601 text and reads back`() {
        val encoded = EventHeaders.encodeOccurredAt(occurredAt)

        assertEquals("2026-12-15T19:30:00.123456Z", encoded.decodeToString())
        assertEquals(occurredAt.right(), EventHeaders.decodeOccurredAt(encoded))
    }

    @Test
    fun `a missing header is reported as missing`() {
        assertEquals(HeaderError.Missing(EventHeaders.EVENT_ID).left(), EventHeaders.decodeEventId(null))
        assertEquals(HeaderError.Missing(EventHeaders.OCCURRED_AT).left(), EventHeaders.decodeOccurredAt(null))
    }

    @Test
    fun `a value that is not an event id is reported with its text`() {
        val malformed = listOf("not-a-uuid", "1-2-3-4-5", "", "0193b2a4-5c1e-7d2f-8a3b-4c5d6e7f8091 ")

        assertEquals(
            malformed.map { HeaderError.Malformed(EventHeaders.EVENT_ID, it).left() },
            malformed.map { EventHeaders.decodeEventId(it.encodeToByteArray()) },
        )
    }

    @Test
    fun `a value that is not an instant is reported with its text`() {
        val malformed = listOf("yesterday", "2026-12-15", "2026-12-15T19:30:00")

        assertEquals(
            malformed.map { HeaderError.Malformed(EventHeaders.OCCURRED_AT, it).left() },
            malformed.map { EventHeaders.decodeOccurredAt(it.encodeToByteArray()) },
        )
    }

    @Test
    fun `a value that is not UTF-8 is malformed`() {
        val notUtf8 = byteArrayOf(0xC3.toByte(), 0x28)

        assertEquals(
            HeaderError.Malformed(EventHeaders.EVENT_ID, notUtf8.decodeToString()).left(),
            EventHeaders.decodeEventId(notUtf8),
        )
    }
}
