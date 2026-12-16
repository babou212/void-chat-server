package org.voidchat.common.events

import arrow.core.left
import arrow.core.right
import org.junit.jupiter.api.Test
import org.voidchat.protocol.Snowflake
import java.util.UUID
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals

class EventBytesTest {
    @Test
    fun `an id key is its 8 bytes, most significant first`() {
        assertContentEquals(
            byteArrayOf(0x01, 0x23, 0x45, 0x67, 0x89.toByte(), 0xAB.toByte(), 0xCD.toByte(), 0xEF.toByte()),
            Snowflake(0x0123_4567_89AB_CDEF).toEventKey(),
        )
    }

    @Test
    fun `an event id is 16 bytes, most significant first, and reads back`() {
        val eventId = UUID.fromString("0193a5b2-7c4d-7e8f-9a0b-1c2d3e4f5a6b")
        val bytes = eventId.toBytes()

        assertEquals("0193a5b27c4d7e8f9a0b1c2d3e4f5a6b", bytes.joinToString("") { "%02x".format(it) })
        assertEquals(eventId.right(), eventIdOf(bytes))
    }

    @Test
    fun `bytes that are not 16 long are not an event id`() {
        assertEquals(EventIdError.WrongLength(15).left(), eventIdOf(ByteArray(15)))
        assertEquals(EventIdError.WrongLength(0).left(), eventIdOf(ByteArray(0)))
    }
}
