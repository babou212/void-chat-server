package org.voidchat.protocol.mappers

import org.junit.jupiter.api.Test
import org.voidchat.proto.canary.v1.pinged
import org.voidchat.protocol.ProtocolJson
import org.voidchat.protocol.Snowflake
import org.voidchat.protocol.canary.CanaryPingDto
import kotlin.test.assertEquals

class CanaryMappersTest {
    private val pingId = Snowflake.compose(sinceEpochMs = 86_400_000, worker = 3, sequence = 1)
    private val authorId = Snowflake.compose(sinceEpochMs = 1_000, worker = 1, sequence = 0)
    private val event =
        pinged {
            id = pingId.value
            userId = authorId.value
            text = "ping"
        }

    @Test
    fun `a Pinged event maps to the ping clients see`() {
        assertEquals(CanaryPingDto(id = pingId, userId = authorId, text = "ping"), event.toDto())
    }

    @Test
    fun `the mapped ping renders with snake_case names and string ids`() {
        assertEquals(
            """{"id":"${pingId.value}","user_id":"${authorId.value}","text":"ping"}""",
            ProtocolJson.encodeToString(CanaryPingDto.serializer(), event.toDto()),
        )
    }
}
