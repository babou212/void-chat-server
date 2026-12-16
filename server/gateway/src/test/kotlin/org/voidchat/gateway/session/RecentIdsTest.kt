package org.voidchat.gateway.session

import org.junit.jupiter.api.Test
import java.util.UUID
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNotEquals
import kotlin.test.assertSame
import kotlin.test.assertTrue

class RecentIdsTest {
    private val ids = List(5) { UUID.randomUUID() }

    @Test
    fun `remembers ids up to its capacity, forgetting the oldest first`() {
        val recent = ids.fold(RecentIds.empty(3)) { window, id -> window.remember(id) }

        assertEquals(3, recent.size)
        assertFalse(ids[0] in recent)
        assertFalse(ids[1] in recent)
        assertTrue(ids.drop(2).all { it in recent })
    }

    @Test
    fun `an id remembered again changes nothing`() {
        val recent = RecentIds.empty(3).remember(ids[0]).remember(ids[1])

        assertSame(recent, recent.remember(ids[0]))
    }

    @Test
    fun `the default window is 65,536 ids`() {
        val full = (1..RecentIds.DEFAULT_CAPACITY + 1).fold(RecentIds.empty()) { window, n -> window.remember(UUID(0, n.toLong())) }

        assertEquals(65_536, full.size)
        assertFalse(UUID(0, 1) in full)
        assertTrue(UUID(0, 2) in full)
    }

    @Test
    fun `two windows built the same way are equal`() {
        val built = List(2) { ids.fold(RecentIds.empty(3)) { window, id -> window.remember(id) } }

        assertEquals(built[0], built[1])
        assertEquals(built[0].hashCode(), built[1].hashCode())
        assertNotEquals(RecentIds.empty(3).remember(ids[0]), RecentIds.empty(3).remember(ids[1]), "Another id")
        assertNotEquals(RecentIds.empty(3).remember(ids[0]), RecentIds.empty(4).remember(ids[0]), "Another capacity")
    }

    @Test
    fun `a window of no ids is a bug`() {
        assertFailsWith<IllegalArgumentException> { RecentIds.empty(0) }
    }
}
