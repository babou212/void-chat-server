package org.voidchat.common.events

import org.apache.kafka.common.config.TopicConfig
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import kotlin.test.assertEquals

class GatewayInboxTopicTest {
    @Test
    fun `the inbox has one partition per slot and keeps records for an hour`() {
        val topic = gatewayInboxTopic(128)

        assertEquals(Topics.GATEWAY_INBOX, topic.name())
        assertEquals(128, topic.numPartitions())
        assertEquals("3600000", topic.configs()[TopicConfig.RETENTION_MS_CONFIG])
    }

    @Test
    fun `an inbox without partitions is a configuration mistake`() {
        assertThrows<IllegalArgumentException> { gatewayInboxTopic(0) }
    }
}
