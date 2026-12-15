package org.voidchat.common.idempotency

import arrow.core.getOrElse
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.composite.CompositeMeterRegistry
import io.micrometer.observation.ObservationRegistry
import io.r2dbc.spi.ConnectionFactory
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.springframework.beans.factory.ObjectProvider
import org.springframework.boot.autoconfigure.AutoConfiguration
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean
import org.springframework.boot.context.properties.EnableConfigurationProperties
import org.springframework.boot.r2dbc.autoconfigure.R2dbcAutoConfiguration
import org.springframework.boot.r2dbc.autoconfigure.R2dbcTransactionManagerAutoConfiguration
import org.springframework.context.annotation.Bean
import org.springframework.core.env.Environment
import org.springframework.r2dbc.core.DatabaseClient
import org.springframework.transaction.ReactiveTransactionManager
import org.springframework.transaction.reactive.TransactionalOperator
import org.voidchat.common.kafka.APPLICATION_NAME
import org.voidchat.common.kafka.EventHandler
import org.voidchat.common.kafka.consumerGroup
import java.time.Clock

/**
 * Gives a service that consumes events (it has an [EventHandler] bean) and has a database through R2DBC its
 * [ProcessedEvents], named after `spring.application.name` like its consumer group, and the job that prunes them.
 * The table comes with the common migrations.
 */
@AutoConfiguration(after = [R2dbcAutoConfiguration::class, R2dbcTransactionManagerAutoConfiguration::class])
@ConditionalOnClass(DatabaseClient::class, TransactionalOperator::class, ConsumerRecord::class)
@ConditionalOnBean(ConnectionFactory::class, ReactiveTransactionManager::class, EventHandler::class)
@EnableConfigurationProperties(IdempotencyProperties::class)
class IdempotencyAutoConfiguration {
    @Bean
    @ConditionalOnMissingBean
    fun idempotencyTelemetry(
        meterRegistry: ObjectProvider<MeterRegistry>,
        observationRegistry: ObjectProvider<ObservationRegistry>,
    ): IdempotencyTelemetry =
        IdempotencyTelemetry(
            meterRegistry.getIfUnique { CompositeMeterRegistry() },
            observationRegistry.getIfUnique { ObservationRegistry.NOOP },
        )

    @Bean
    @ConditionalOnMissingBean
    fun processedEvents(
        connectionFactory: ConnectionFactory,
        databaseClient: ObjectProvider<DatabaseClient>,
        transactionManager: ReactiveTransactionManager,
        environment: Environment,
        telemetry: IdempotencyTelemetry,
    ): ProcessedEvents =
        ProcessedEvents(
            db = databaseClient.getIfUnique { DatabaseClient.create(connectionFactory) },
            transactions = TransactionalOperator.create(transactionManager),
            consumer =
                consumerGroup(environment.getProperty(APPLICATION_NAME))
                    .getOrElse { error -> throw IllegalStateException(error.message) },
            telemetry = telemetry,
        )

    @Bean
    @ConditionalOnMissingBean
    fun processedEventsPruner(
        connectionFactory: ConnectionFactory,
        databaseClient: ObjectProvider<DatabaseClient>,
        settings: IdempotencyProperties,
        telemetry: IdempotencyTelemetry,
        clock: ObjectProvider<Clock>,
    ): ProcessedEventsPruner =
        ProcessedEventsPruner(
            db = databaseClient.getIfUnique { DatabaseClient.create(connectionFactory) },
            settings = settings,
            telemetry = telemetry,
            clock = clock.getIfUnique { Clock.systemUTC() },
        )
}
