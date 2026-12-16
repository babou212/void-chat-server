package org.voidchat.canary

import org.apache.kafka.common.config.TopicConfig
import org.voidchat.common.events.Topics
import org.voidchat.proto.canary.v1.canaryEvent
import org.voidchat.proto.canary.v1.pinged
import org.voidchat.protocol.Snowflake
import org.voidchat.protocol.canary.CanaryPingDto
import org.voidchat.protocol.mappers.toDto
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.time.Instant

class PingTest {
    // 1,234,567 ms after the id epoch: 2026-01-01T00:20:34.567Z.
    private val ping = Ping(Snowflake.compose(sinceEpochMs = 1_234_567, worker = 3, sequence = 9), Snowflake(42), PingText("hello"))

    @Test
    fun `its event is a Pinged with its id, user id and text`() {
        assertEquals(
            canaryEvent {
                pinged =
                    pinged {
                        id = ping.id.value
                        userId = 42
                        text = "hello"
                    }
            },
            ping.toEvent(),
        )
    }

    @Test
    fun `clients see it with created_at the time in its id`() {
        assertEquals(
            CanaryPingDto(ping.id, Snowflake(42), "hello", Instant.parse("2026-01-01T00:20:34.567Z")),
            ping.toPinged().toDto(),
        )
    }

    @Test
    fun `canary_events has 12 partitions and keeps records for 7 days`() {
        val topic = canaryEventsTopicSpec()

        assertEquals(Topics.CANARY_EVENTS, topic.name())
        assertEquals(12, topic.numPartitions())
        assertEquals((7L * 24 * 60 * 60 * 1000).toString(), topic.configs()[TopicConfig.RETENTION_MS_CONFIG])
    }
}
