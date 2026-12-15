package org.voidchat.common.redis

import arrow.core.left
import arrow.core.right
import org.junit.jupiter.api.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

class NodeRefTest {
    @Test
    fun `writes slot and epoch separated by a colon`() {
        assertEquals("2:7", NodeRef(slot = 2, epoch = 7).member())
    }

    @Test
    fun `reads back what it writes`() {
        val nodes = listOf(NodeRef(0, 0), NodeRef(2, 7), NodeRef(127, Long.MAX_VALUE))

        assertEquals(nodes.map { it.right() }, nodes.map { NodeRef.parse(it.member()) })
    }

    @Test
    fun `rejects text that is not a slot and an epoch in decimal`() {
        val cases: List<Pair<String, (String) -> NodeRefError>> =
            listOf(
                "" to NodeRefError::NotSlotAndEpoch,
                "2" to NodeRefError::NotSlotAndEpoch,
                "2:7:1" to NodeRefError::NotSlotAndEpoch,
                ":7" to NodeRefError::InvalidSlot,
                "a:7" to NodeRefError::InvalidSlot,
                "-1:7" to NodeRefError::InvalidSlot,
                "+2:7" to NodeRefError::InvalidSlot,
                " 2:7" to NodeRefError::InvalidSlot,
                "2147483648:7" to NodeRefError::InvalidSlot,
                "2:" to NodeRefError::InvalidEpoch,
                "2:x" to NodeRefError::InvalidEpoch,
                "2:-7" to NodeRefError::InvalidEpoch,
                "2:7 " to NodeRefError::InvalidEpoch,
                "2:9223372036854775808" to NodeRefError::InvalidEpoch,
            )

        assertEquals(
            cases.map { (text, error) -> text to error(text).left() },
            cases.map { (text, _) -> text to NodeRef.parse(text) },
        )
    }

    @Test
    fun `a negative slot or epoch is a bug in the caller`() {
        assertFailsWith<IllegalArgumentException> { NodeRef(slot = -1, epoch = 0) }
        assertFailsWith<IllegalArgumentException> { NodeRef(slot = 0, epoch = -1) }
    }
}
