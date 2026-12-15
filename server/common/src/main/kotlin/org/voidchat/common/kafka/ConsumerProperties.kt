package org.voidchat.common.kafka

import org.springframework.boot.context.properties.ConfigurationProperties
import java.time.Duration

/**
 * Settings of the event consumers, under `voidchat.kafka.consumer`. Connection and security settings come from
 * `spring.kafka.*`.
 *
 * @property concurrency consumer threads per handler. Each partition is read by one thread at a time, so order
 * within a partition holds whatever the number.
 * @property retry the backoff between deliveries of a record whose handler threw. There is no limit on attempts.
 */
@ConfigurationProperties("voidchat.kafka.consumer")
data class ConsumerProperties(
    val concurrency: Int = 1,
    val retry: Retry = Retry(),
) {
    /**
     * The backoff grows from [initialInterval] by [multiplier] up to [maxInterval]. The consumer thread sleeps
     * between attempts without polling, so [maxInterval] plus the handler's own time must stay under the consumer's
     * `max.poll.interval.ms` (five minutes by default).
     */
    data class Retry(
        val initialInterval: Duration = Duration.ofMillis(200),
        val multiplier: Double = 2.0,
        val maxInterval: Duration = Duration.ofSeconds(30),
    ) {
        init {
            require(initialInterval.isPositive) { "voidchat.kafka.consumer.retry.initial-interval must be positive, was $initialInterval" }
            require(multiplier >= 1.0) { "voidchat.kafka.consumer.retry.multiplier must be at least 1, was $multiplier" }
            require(maxInterval >= initialInterval) {
                "voidchat.kafka.consumer.retry.max-interval ($maxInterval) must not be below the initial interval ($initialInterval)"
            }
        }
    }

    init {
        require(concurrency > 0) { "voidchat.kafka.consumer.concurrency must be positive, was $concurrency" }
    }
}
