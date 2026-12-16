package org.voidchat.common.outbox

import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.composite.CompositeMeterRegistry
import io.micrometer.observation.ObservationRegistry
import io.r2dbc.postgresql.PostgresqlConnectionFactory
import io.r2dbc.spi.ConnectionFactory
import io.r2dbc.spi.Wrapped
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.common.serialization.ByteArraySerializer
import org.springframework.beans.factory.ObjectProvider
import org.springframework.boot.autoconfigure.AutoConfiguration
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean
import org.springframework.boot.autoconfigure.condition.ConditionalOnBooleanProperty
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean
import org.springframework.boot.context.properties.EnableConfigurationProperties
import org.springframework.boot.kafka.autoconfigure.KafkaAutoConfiguration
import org.springframework.boot.kafka.autoconfigure.KafkaConfigBuilder
import org.springframework.boot.kafka.autoconfigure.KafkaConnectionDetails
import org.springframework.boot.kafka.autoconfigure.KafkaProperties
import org.springframework.boot.r2dbc.autoconfigure.R2dbcAutoConfiguration
import org.springframework.context.annotation.Bean
import org.springframework.r2dbc.core.DatabaseClient
import java.time.Clock

/**
 * Runs an [OutboxRelay] in a service that has a Postgres database through R2DBC and Kafka, unless
 * `voidchat.outbox.enabled` is false. The producer takes its connection and security settings from
 * `spring.kafka.*` (and Boot's Kafka connection details), with the relay's own settings on top. Beside it, an
 * [OutboxBacklogSampler] reports the backlog.
 */
@AutoConfiguration(after = [R2dbcAutoConfiguration::class, KafkaAutoConfiguration::class])
@ConditionalOnClass(DatabaseClient::class, PostgresqlConnectionFactory::class, KafkaProducer::class, KafkaConfigBuilder::class)
@ConditionalOnBean(ConnectionFactory::class)
@ConditionalOnBooleanProperty(name = ["voidchat.outbox.enabled"], matchIfMissing = true)
@EnableConfigurationProperties(OutboxProperties::class, KafkaProperties::class)
class OutboxAutoConfiguration {
    /** The relay's metrics and spans, shared by the relay and the backlog sampler. */
    @Bean
    @ConditionalOnMissingBean
    fun outboxTelemetry(
        meterRegistry: ObjectProvider<MeterRegistry>,
        observationRegistry: ObjectProvider<ObservationRegistry>,
    ): OutboxTelemetry =
        OutboxTelemetry(
            meterRegistry.getIfUnique { CompositeMeterRegistry() },
            observationRegistry.getIfUnique { ObservationRegistry.NOOP },
        )

    @Bean
    @ConditionalOnMissingBean
    fun outboxBacklogSampler(
        connectionFactory: ConnectionFactory,
        settings: OutboxProperties,
        telemetry: OutboxTelemetry,
        clock: ObjectProvider<Clock>,
    ): OutboxBacklogSampler =
        OutboxBacklogSampler(
            DatabaseClient.create(connectionFactory),
            settings.backlogInterval,
            telemetry,
            clock.getIfUnique { Clock.systemUTC() },
        )

    @Bean
    @ConditionalOnMissingBean
    fun outboxRelay(
        connectionFactory: ConnectionFactory,
        kafkaProperties: KafkaProperties,
        kafkaConnectionDetails: ObjectProvider<KafkaConnectionDetails>,
        settings: OutboxProperties,
        telemetry: OutboxTelemetry,
        clock: ObjectProvider<Clock>,
    ): OutboxRelay =
        outboxRelay(
            connectionFactory = connectionFactory,
            kafkaConfig =
                KafkaConfigBuilder
                    .of(kafkaProperties)
                    .producer()
                    .withConnectionDetails(kafkaConnectionDetails.getIfAvailable())
                    .build(),
            settings = settings,
            telemetry = telemetry,
            clock = clock.getIfUnique { Clock.systemUTC() },
        )
}

/**
 * A relay for the database behind [connectionFactory], publishing with [kafkaConfig] plus [relayProducerConfig].
 * The relay's leader connection is opened on the Postgres factory inside [connectionFactory] (under its pool and
 * any proxies), so it never holds a pooled connection.
 */
fun outboxRelay(
    connectionFactory: ConnectionFactory,
    kafkaConfig: Map<String, Any>,
    settings: OutboxProperties,
    telemetry: OutboxTelemetry,
    clock: Clock,
): OutboxRelay {
    val postgres =
        checkNotNull(connectionFactory.postgresqlConnectionFactory()) {
            "The outbox relay needs a Postgres database through r2dbc-postgresql; found ${connectionFactory::class.qualifiedName}"
        }
    val producerConfig = relayProducerConfig(kafkaConfig)
    return OutboxRelay(postgres, { KafkaProducer<ByteArray?, ByteArray>(producerConfig) }, settings, telemetry, clock)
}

/**
 * The relay's producer settings over [base]: every replica acknowledges, the producer is idempotent (so its own
 * retries neither duplicate nor reorder), nothing waits to fill a batch, and keys and values are bytes. The
 * delivery timeout stays Kafka's default (two minutes) unless [base] sets one.
 */
fun relayProducerConfig(base: Map<String, Any>): Map<String, Any> =
    base +
        mapOf(
            ProducerConfig.ACKS_CONFIG to "all",
            ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG to true,
            ProducerConfig.LINGER_MS_CONFIG to 0,
            ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG to ByteArraySerializer::class.java,
            ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG to ByteArraySerializer::class.java,
        )

/** The Postgres factory under any pool or proxy wrapped around this one, if there is one. */
fun ConnectionFactory.postgresqlConnectionFactory(): PostgresqlConnectionFactory? =
    generateSequence(this) { factory -> (factory as? Wrapped<*>)?.unwrap() as? ConnectionFactory }
        .take(MAX_WRAPPERS)
        .filterIsInstance<PostgresqlConnectionFactory>()
        .firstOrNull()

private const val MAX_WRAPPERS = 16
