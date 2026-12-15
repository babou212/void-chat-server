package org.voidchat.common.redis

import org.junit.jupiter.api.Test
import org.voidchat.protocol.Snowflake
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

class RegistryKeysTest {
    private val id = Snowflake(123_456_789_012_345_678L)

    @Test
    fun `names the registry keys`() {
        assertEquals(
            listOf("gw:epoch", "gw:slot:5", "route:u:123456789012345678", "route:g:123456789012345678", "open:g:123456789012345678"),
            listOf(
                RegistryKeys.GATEWAY_EPOCH,
                RegistryKeys.gatewaySlot(5),
                RegistryKeys.userRoute(id),
                RegistryKeys.guildRoute(id),
                RegistryKeys.openGuild(id),
            ),
        )
    }

    @Test
    fun `a negative slot is a bug in the caller`() {
        assertFailsWith<IllegalArgumentException> { RegistryKeys.gatewaySlot(-1) }
    }
}
