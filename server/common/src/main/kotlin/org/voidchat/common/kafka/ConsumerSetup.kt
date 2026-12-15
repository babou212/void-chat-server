package org.voidchat.common.kafka

import arrow.core.Either
import arrow.core.left
import arrow.core.right
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.common.serialization.ByteArrayDeserializer
import org.springframework.util.backoff.ExponentialBackOff

/** Why the event consumers of a service cannot be set up. Each is a configuration mistake, reported at startup. */
sealed interface ConsumerSetupError {
    val message: String

    data object MissingApplicationName : ConsumerSetupError {
        override val message: String
            get() =
                "spring.application.name must be set in a service with event handlers: it is their consumer group, " +
                    "part of their dead-letter topics' names, and the consumer name of ProcessedEvents"
    }

    data class InvalidApplicationName(
        val name: String,
    ) : ConsumerSetupError {
        override val message: String
            get() =
                "spring.application.name '$name' cannot name a consumer group and dead-letter topics: " +
                    "use letters, digits, '.', '_' and '-'"
    }

    data class DuplicateTopics(
        val topics: Set<String>,
    ) : ConsumerSetupError {
        override val message: String
            get() = "More than one EventHandler for $topics: a service has one handler per topic, since its handlers share a consumer group"
    }
}

// Legal in a Kafka topic name, with room left for the topic and ".dlq" in the dead-letter topic's.
private val consumerName = Regex("[a-zA-Z0-9._-]{1,100}")

/** The consumer group, and consumer name, of a service called [applicationName]. */
fun consumerGroup(applicationName: String?): Either<ConsumerSetupError, String> =
    when {
        applicationName.isNullOrBlank() -> ConsumerSetupError.MissingApplicationName.left()
        !consumerName.matches(applicationName) -> ConsumerSetupError.InvalidApplicationName(applicationName).left()
        else -> applicationName.right()
    }

/** [handlers], unless two of them read the same topic. */
fun distinctTopics(handlers: List<EventHandler<*>>): Either<ConsumerSetupError, List<EventHandler<*>>> {
    val repeated =
        handlers
            .groupingBy { it.topic }
            .eachCount()
            .filterValues { it > 1 }
            .keys
    return if (repeated.isEmpty()) handlers.right() else ConsumerSetupError.DuplicateTopics(repeated).left()
}

/**
 * The event consumers' settings over [base]: the service's consumer group, offsets committed by the container only
 * (never automatically in the background), and keys and values read as bytes. A group with no committed offset
 * starts at the beginning of the topic, so a new service misses nothing, unless [base] says otherwise.
 */
fun eventConsumerConfig(
    base: Map<String, Any>,
    group: String,
): Map<String, Any> =
    mapOf<String, Any>(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG to "earliest") +
        base +
        mapOf(
            ConsumerConfig.GROUP_ID_CONFIG to group,
            ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG to false,
            ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG to ByteArrayDeserializer::class.java,
            ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG to ByteArrayDeserializer::class.java,
        )

/** The backoff between deliveries of a failing record: exponential up to the max interval, and never giving up. */
fun retryBackOff(retry: ConsumerProperties.Retry): ExponentialBackOff =
    ExponentialBackOff(retry.initialInterval.toMillis(), retry.multiplier).apply {
        maxInterval = retry.maxInterval.toMillis()
        // Spring's defaults already allow unlimited attempts and time; set anyway, since the policy depends on it.
        maxElapsedTime = Long.MAX_VALUE
        maxAttempts = Long.MAX_VALUE
    }
