package org.voidchat.fanout

import io.lettuce.core.api.StatefulRedisConnection
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.observation.ObservationRegistry
import org.apache.kafka.clients.admin.NewTopic
import org.apache.kafka.clients.producer.KafkaProducer
import org.springframework.beans.factory.ObjectProvider
import org.springframework.boot.context.properties.EnableConfigurationProperties
import org.springframework.boot.kafka.autoconfigure.KafkaConfigBuilder
import org.springframework.boot.kafka.autoconfigure.KafkaConnectionDetails
import org.springframework.boot.kafka.autoconfigure.KafkaProperties
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.voidchat.common.events.gatewayInboxTopic
import org.voidchat.common.kafka.EventHandler
import org.voidchat.common.outbox.relayProducerConfig
import org.voidchat.common.redis.Redis
import org.voidchat.common.redis.RedisRole
import org.voidchat.proto.canary.v1.CanaryEvent

/** fanout's beans: the gateway inbox topic and its producer, the router, and one handler per topic it reads. */
@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(GatewayInboxProperties::class)
class FanoutConfiguration {
    /** fanout writes the gateway inbox and gateway reads it; both declare it, so neither has to start first. */
    @Bean
    fun gatewayInbox(properties: GatewayInboxProperties): NewTopic = gatewayInboxTopic(properties.inboxPartitions)

    @Bean
    fun fanoutTelemetry(
        meters: MeterRegistry,
        observations: ObjectProvider<ObservationRegistry>,
    ): FanoutTelemetry = FanoutTelemetry(meters, observations.getIfUnique { ObservationRegistry.NOOP })

    @Bean
    fun router(
        @Redis(RedisRole.STATE) connection: StatefulRedisConnection<String, String>,
        properties: GatewayInboxProperties,
        telemetry: FanoutTelemetry,
    ): Router = Router(connection, properties.inboxPartitions, telemetry)

    /**
     * The inbox, with a producer that takes its connection and security settings from `spring.kafka.*` and Boot's
     * Kafka connection details, and the outbox relay's settings on top: every replica acknowledges, the producer is
     * idempotent, nothing waits to fill a batch, and keys and values are bytes. Spring closes it on shutdown, after the
     * consumers have stopped.
     */
    @Bean
    fun inbox(
        kafkaProperties: KafkaProperties,
        connectionDetails: ObjectProvider<KafkaConnectionDetails>,
        telemetry: FanoutTelemetry,
    ): Inbox {
        val base =
            KafkaConfigBuilder
                .of(kafkaProperties)
                .producer()
                .withConnectionDetails(connectionDetails.getIfAvailable())
                .build()
        return Inbox(KafkaProducer(relayProducerConfig(base)), telemetry)
    }

    @Bean
    fun canaryEventHandler(
        router: Router,
        inbox: Inbox,
    ): EventHandler<CanaryEvent> = canaryEvents(router, inbox)
}
