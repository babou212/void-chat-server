package org.voidchat.protocol.mappers

import org.junit.jupiter.api.Test
import org.voidchat.proto.canary.v1.pinged
import org.voidchat.protocol.ProtocolJson
import org.voidchat.protocol.Snowflake
import org.voidchat.protocol.canary.CanaryPingDto
import kotlin.test.assertEquals
import kotlin.time.Instant

class CanaryMappersTest {
    // One day after the id epoch (2026-01-01T00:00:00Z).
    private val pingId = Snowflake.compose(sinceEpochMs = 86_400_000, worker = 3, sequence = 1)
    private val authorId = Snowflake.compose(sinceEpochMs = 1_000, worker = 1, sequence = 0)
    private val event =
        pinged {
            id = pingId.value
            userId = authorId.value
            text = "ping"
        }

    @Test
    fun `a Pinged event maps to the ping clients see, created at the time in its id`() {
        assertEquals(
            CanaryPingDto(id = pingId, userId = authorId, text = "ping", createdAt = Instant.parse("2026-01-02T00:00:00Z")),
            event.toDto(),
        )
    }

    @Test
    fun `the mapped ping renders with snake_case names, string ids and an ISO-8601 time`() {
        assertEquals(
            """{"id":"${pingId.value}","user_id":"${authorId.value}","text":"ping","created_at":"2026-01-02T00:00:00Z"}""",
            ProtocolJson.encodeToString(CanaryPingDto.serializer(), event.toDto()),
        )
    }
}
