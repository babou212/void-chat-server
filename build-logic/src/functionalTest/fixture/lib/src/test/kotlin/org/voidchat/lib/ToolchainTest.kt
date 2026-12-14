package org.voidchat.lib

import org.junit.jupiter.api.Test
import kotlin.test.assertEquals

class ToolchainTest {
    @Test
    fun `runs on JDK 25`() {
        assertEquals(25, Runtime.version().feature())
        assertEquals("hello void", greeting("void"))
    }
}
