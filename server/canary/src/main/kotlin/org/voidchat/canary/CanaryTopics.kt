package org.voidchat.canary

import org.apache.kafka.clients.admin.NewTopic
import org.apache.kafka.common.config.TopicConfig
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.kafka.config.TopicBuilder
import org.voidchat.common.events.Topics
import java.time.Duration

/** Partitions of `canary.events`. */
const val CANARY_EVENTS_PARTITIONS = 12

/** How long `canary.events` keeps a record. */
val CANARY_EVENTS_RETENTION: Duration = Duration.ofDays(7)

/**
 * The topics the canary writes. Boot's KafkaAdmin creates them at startup, before the outbox relay publishes: a row
 * for a topic that does not exist would hold up the relay.
 */
@Configuration(proxyBeanMethods = false)
class CanaryTopics {
    @Bean
    fun canaryEventsTopic(): NewTopic = canaryEventsTopicSpec()
}

/** `canary.events`, keyed by user id: [CANARY_EVENTS_PARTITIONS] partitions, kept [CANARY_EVENTS_RETENTION]. */
fun canaryEventsTopicSpec(): NewTopic =
    TopicBuilder
        .name(Topics.CANARY_EVENTS)
        .partitions(CANARY_EVENTS_PARTITIONS)
        .config(TopicConfig.RETENTION_MS_CONFIG, CANARY_EVENTS_RETENTION.toMillis().toString())
        .build()
