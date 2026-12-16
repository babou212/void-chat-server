package org.voidchat.common.events

import org.apache.kafka.clients.admin.NewTopic
import org.apache.kafka.common.config.TopicConfig
import org.springframework.kafka.config.TopicBuilder
import kotlin.time.Duration
import kotlin.time.Duration.Companion.hours

/** How long [Topics.GATEWAY_INBOX] keeps records. A node reads its partition from the end, so an hour is plenty. */
val GATEWAY_INBOX_RETENTION: Duration = 1.hours

/**
 * The declaration of [Topics.GATEWAY_INBOX]: [partitions] partitions, one per gateway slot
 * (`voidchat.gateway.inbox-partitions`), kept for [GATEWAY_INBOX_RETENTION]. fanout writes the topic and gateway reads
 * it; both declare it, so neither has to start first. A count below one is a configuration mistake and throws.
 */
fun gatewayInboxTopic(partitions: Int): NewTopic {
    require(partitions > 0) { "gateway.inbox needs at least one partition, was $partitions" }
    return TopicBuilder
        .name(Topics.GATEWAY_INBOX)
        .partitions(partitions)
        .config(TopicConfig.RETENTION_MS_CONFIG, GATEWAY_INBOX_RETENTION.inWholeMilliseconds.toString())
        .build()
}
