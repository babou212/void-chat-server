package org.voidchat.common.kafka

import arrow.core.Either
import arrow.core.getOrElse
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.observation.ObservationRegistry
import org.springframework.beans.factory.ObjectProvider
import org.springframework.boot.autoconfigure.AutoConfiguration
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean
import org.springframework.boot.context.properties.EnableConfigurationProperties
import org.springframework.boot.kafka.autoconfigure.KafkaAutoConfiguration
import org.springframework.boot.kafka.autoconfigure.KafkaConfigBuilder
import org.springframework.boot.kafka.autoconfigure.KafkaConnectionDetails
import org.springframework.boot.kafka.autoconfigure.KafkaProperties
import org.springframework.context.annotation.Bean
import org.springframework.core.env.Environment
import org.springframework.kafka.config.TopicBuilder
import org.springframework.kafka.core.KafkaAdmin
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer

/**
 * Consumes with the service's [EventHandler] beans, if it has any: one listener container per handler, in the
 * consumer group named by `spring.application.name` (startup fails without it), and a dead-letter topic declared
 * per handler, which Boot's KafkaAdmin creates before the containers start. Connection and security settings come
 * from `spring.kafka.*` and Boot's Kafka connection details; the group, deserializers and commits are the chassis's.
 */
@AutoConfiguration(after = [KafkaAutoConfiguration::class])
@ConditionalOnClass(ConcurrentMessageListenerContainer::class, KafkaConfigBuilder::class)
@ConditionalOnBean(EventHandler::class)
@EnableConfigurationProperties(ConsumerProperties::class, KafkaProperties::class)
class EventConsumersAutoConfiguration {
    @Bean
    fun deadLetterTopics(
        handlers: List<EventHandler<*>>,
        environment: Environment,
    ): KafkaAdmin.NewTopics {
        // Partitions and replicas are the broker's defaults.
        val (group, checked) = checkedSetup(handlers, environment)
        return KafkaAdmin.NewTopics(*checked.map { TopicBuilder.name(deadLetterTopic(it.topic, group)).build() }.toTypedArray())
    }

    @Bean
    @ConditionalOnMissingBean
    fun eventConsumers(
        handlers: List<EventHandler<*>>,
        environment: Environment,
        kafkaProperties: KafkaProperties,
        kafkaConnectionDetails: ObjectProvider<KafkaConnectionDetails>,
        settings: ConsumerProperties,
        meterRegistry: ObjectProvider<MeterRegistry>,
        observationRegistry: ObjectProvider<ObservationRegistry>,
    ): EventConsumers {
        val (group, checked) = checkedSetup(handlers, environment)
        val connection = kafkaConnectionDetails.getIfAvailable()
        val meters = meterRegistry.getIfUnique()
        return eventConsumers(
            handlers = checked,
            group = group,
            consumerConfig =
                KafkaConfigBuilder
                    .of(kafkaProperties)
                    .consumer()
                    .withConnectionDetails(connection)
                    .build(),
            producerConfig =
                KafkaConfigBuilder
                    .of(kafkaProperties)
                    .producer()
                    .withConnectionDetails(connection)
                    .build(),
            settings = settings,
            telemetry = meters?.let(::ConsumerTelemetry) ?: ConsumerTelemetry.noop(),
            meters = meters,
            observations = observationRegistry.getIfUnique(),
        )
    }
}

/**
 * The consumer group named by `spring.application.name`, and [handlers] if they read distinct topics; else fails,
 * naming every mistake at once.
 */
private fun checkedSetup(
    handlers: List<EventHandler<*>>,
    environment: Environment,
): Pair<String, List<EventHandler<*>>> =
    Either
        .zipOrAccumulate(consumerGroup(environment.getProperty(APPLICATION_NAME)), distinctTopics(handlers)) { group, checked ->
            group to checked
        }.getOrElse { errors -> throw IllegalStateException(errors.joinToString("; ") { it.message }) }

internal const val APPLICATION_NAME = "spring.application.name"
