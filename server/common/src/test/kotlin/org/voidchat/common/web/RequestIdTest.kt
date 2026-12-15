package org.voidchat.common.web

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class RequestIdTest {
    @Test
    fun `safe ids are 1 to 128 letters, digits, dots, underscores and dashes`() {
        assertTrue(listOf("a", "edge-1.a_b", "0f8fad5b-d9cb-469f-a165-70867728950e", "x".repeat(128)).all(::isSafeRequestId))
        assertFalse(listOf("", "x".repeat(129), "a b", "a/b", "<script>", "a\nb", "é").any(::isSafeRequestId))
    }

    @Test
    fun `a safe header is kept`() {
        assertEquals("edge-1", requestIdFor("edge-1") { "new" })
    }

    @Test
    fun `a missing or unsafe header gets a new id`() {
        assertEquals("new", requestIdFor(null) { "new" })
        assertEquals("new", requestIdFor("a b") { "new" })
        assertEquals("new", requestIdFor("x".repeat(129)) { "new" })
    }
}
