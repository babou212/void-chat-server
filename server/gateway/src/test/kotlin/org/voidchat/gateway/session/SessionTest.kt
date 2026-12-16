package org.voidchat.gateway.session

import arrow.core.left
import org.junit.jupiter.api.Test
import org.voidchat.protocol.Snowflake
import java.time.Duration
import java.time.Instant
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNotEquals
import kotlin.test.assertNull
import kotlin.test.assertTrue

class SessionTest {
    private val start = Instant.parse("2026-12-15T12:00:00Z")
    private val window = Duration.ofSeconds(90)
    private val open = Session.open(SessionId("a".repeat(32)), Snowflake(7), ConnectionId(1), bufferSize = 3)

    private fun Session.deliverAll(count: Int): Session = (1..count).fold(this) { session, n -> session.deliver("E", "$n").first }

    @Test
    fun `delivers with the next sequence number, attached or detached`() {
        val (attached, first) = open.deliver("E", "1")
        val (detached, second) = attached.detach(start).deliver("E", "2")

        assertEquals(1L to 2L, first.seq to second.seq)
        assertEquals(2L, detached.lastSeq)
        assertNull(detached.connection)
    }

    @Test
    fun `resume replays the frames after the sequence number`() {
        val session = open.deliverAll(3)

        assertEquals(listOf("2", "3"), session.resume(1).getOrNull()?.map { it.json })
    }

    @Test
    fun `resume from a frame that rolled out, or one not yet sent, is a gap`() {
        val session = open.deliverAll(5)

        assertEquals(ReplayGap.Evicted(1, 3).left(), session.resume(1))
        assertEquals(ReplayGap.Ahead(6, 5).left(), session.resume(6))
    }

    @Test
    fun `a detached session expires at the end of the resume window, counted from the first detach`() {
        val detached = open.detach(start).detach(start.plusSeconds(30))

        assertFalse(detached.expired(start.plus(window).minusMillis(1), window))
        assertTrue(detached.expired(start.plus(window), window))
    }

    @Test
    fun `an attached session never expires, and attaching ends the detach`() {
        assertFalse(open.expired(start.plus(window).plus(window), window))

        val reattached = open.detach(start).attach(ConnectionId(2))
        assertEquals(ConnectionId(2), reattached.connection)
        assertFalse(reattached.expired(start.plus(window), window))
    }

    @Test
    fun `two sessions given the same frames are equal`() {
        assertEquals(open.deliverAll(5), open.deliverAll(5))
        assertNotEquals(open.deliverAll(5), open.deliverAll(4))
    }

    @Test
    fun `a session id is the 16 bytes as 32 lower-case hex digits`() {
        val bytes = ByteArray(SESSION_ID_BYTES) { n -> (n * 17 - 128).toByte() }

        assertEquals("8091a2b3c4d5e6f708192a3b4c5d6e7f", sessionIdOf(bytes).value)
        assertEquals("0".repeat(32), sessionIdOf(ByteArray(SESSION_ID_BYTES)).value)
        assertFailsWith<IllegalArgumentException> { sessionIdOf(ByteArray(8)) }
    }
}
