package org.voidchat.gateway.session

import arrow.core.left
import org.junit.jupiter.api.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNotEquals
import kotlin.test.assertSame

class ReplayBufferTest {
    private fun ReplayBuffer.appendAll(count: Int): ReplayBuffer =
        (1..count).fold(this) { buffer, n -> buffer.append("E", "{\"n\":$n}").first }

    @Test
    fun `numbers frames from 1 without holes and hands back the frame with the shared JSON`() {
        val json = "{\"n\":1}"
        val (buffer, frame) = ReplayBuffer.empty(4).append("E", json)

        assertEquals(BufferedFrame(1, "E", json), frame)
        assertSame(json, frame.json, "The frame keeps the JSON it was given, not a copy")
        assertEquals(1L to 1L, buffer.first to buffer.last)
        assertEquals("""{"op":0,"d":{"n":1},"s":1,"t":"E"}""", frame.text())
    }

    @Test
    fun `an empty buffer replays nothing after 0 and nothing ahead of it`() {
        val empty = ReplayBuffer.empty(4)

        assertEquals(emptyList(), empty.after(0).getOrNull())
        assertEquals(ReplayGap.Ahead(1, 0).left(), empty.after(1))
    }

    @Test
    fun `replays the frames after a sequence number, oldest first`() {
        val buffer = ReplayBuffer.empty(4).appendAll(3)

        assertEquals(listOf(2L, 3L), buffer.after(1).getOrNull()?.map { it.seq })
        assertEquals(listOf(1L, 2L, 3L), buffer.after(0).getOrNull()?.map { it.seq })
        assertEquals(emptyList(), buffer.after(3).getOrNull(), "Nothing missed, nothing to replay")
    }

    @Test
    fun `keeps only the last frames up to its capacity`() {
        val buffer = ReplayBuffer.empty(4).appendAll(10)

        assertEquals(4, buffer.size)
        assertEquals(7L to 10L, buffer.first to buffer.last)
        assertEquals(listOf(7L, 8L, 9L, 10L), buffer.after(6).getOrNull()?.map { it.seq }, "The oldest still held follows 6")
        assertEquals(ReplayGap.Evicted(5, 7).left(), buffer.after(5), "Frame 6 is gone")
        assertEquals(ReplayGap.Ahead(11, 10).left(), buffer.after(11))
    }

    @Test
    fun `appending leaves the earlier buffer as it was`() {
        val before = ReplayBuffer.empty(2).appendAll(2)
        before.appendAll(5)

        assertEquals(listOf(1L, 2L), before.after(0).getOrNull()?.map { it.seq })
    }

    @Test
    fun `two buffers built the same way are equal`() {
        val built = List(2) { ReplayBuffer.empty(4).appendAll(6) }

        assertEquals(built[0], built[1])
        assertEquals(built[0].hashCode(), built[1].hashCode())
        assertNotEquals(built[0], ReplayBuffer.empty(4).appendAll(5), "One frame fewer")
        assertNotEquals(ReplayBuffer.empty(4).appendAll(2), ReplayBuffer.empty(5).appendAll(2), "Another capacity")
    }

    @Test
    fun `a buffer for no frames is a bug`() {
        assertFailsWith<IllegalArgumentException> { ReplayBuffer.empty(0) }
    }
}
