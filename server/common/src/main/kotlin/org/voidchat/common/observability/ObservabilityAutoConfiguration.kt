package org.voidchat.common.observability

import io.lettuce.core.api.StatefulRedisConnection
import io.r2dbc.spi.ConnectionFactory
import org.apache.kafka.clients.admin.Admin
import org.springframework.beans.factory.ObjectProvider
import org.springframework.boot.autoconfigure.AutoConfiguration
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.boot.autoconfigure.condition.ConditionalOnWebApplication
import org.springframework.boot.context.properties.EnableConfigurationProperties
import org.springframework.boot.health.contributor.CompositeHealthContributor
import org.springframework.boot.kafka.autoconfigure.KafkaConfigBuilder
import org.springframework.boot.kafka.autoconfigure.KafkaConnectionDetails
import org.springframework.boot.kafka.autoconfigure.KafkaProperties
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Conditional
import org.springframework.context.annotation.Configuration
import org.voidchat.common.redis.Redis
import org.voidchat.common.redis.RedisAutoConfiguration
import org.voidchat.common.redis.RedisRole
import javax.sql.DataSource

/**
 * The parts of the observability defaults that are beans (the properties come from
 * [ObservabilityDefaultsEnvironmentPostProcessor]):
 *
 * - the logging context: a request's id and caller in the MDC of every log line it writes ([LogContext],
 *   [UserLogContextWebFilter], [LogContextFilter]);
 * - the readiness probe's members, each with a timeout, for the stores the service has: `database` (R2DBC, or JDBC
 *   in a servlet service that has a `DataSource`), `kafka` when `spring.kafka.bootstrap-servers` is set, and
 *   `redis` with one member per configured role.
 */
@AutoConfiguration(
    after = [RedisAutoConfiguration::class],
    afterName = [
        "org.springframework.boot.kafka.autoconfigure.KafkaAutoConfiguration",
        "org.springframework.boot.r2dbc.autoconfigure.R2dbcAutoConfiguration",
        "org.springframework.boot.jdbc.autoconfigure.DataSourceAutoConfiguration",
        "org.voidchat.common.jdbc.ServletDataSourceAutoConfiguration",
    ],
)
class ObservabilityAutoConfiguration {
    /** The request id and the user id, registered for context propagation into the MDC. */
    @Bean
    @ConditionalOnMissingBean
    fun logContext(): LogContext = LogContext.register()

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnWebApplication(type = ConditionalOnWebApplication.Type.REACTIVE)
    @ConditionalOnClass(name = ["org.springframework.web.server.WebFilter"])
    class ReactiveLogContext {
        @Bean
        @ConditionalOnMissingBean
        fun userLogContextWebFilter(): UserLogContextWebFilter = UserLogContextWebFilter()
    }

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnWebApplication(type = ConditionalOnWebApplication.Type.SERVLET)
    class ServletLogContext {
        @Bean
        @ConditionalOnMissingBean
        fun logContextFilter(): LogContextFilter = LogContextFilter()
    }

    /**
     * Kafka's health, when the service uses Kafka: when it sets `spring.kafka.bootstrap-servers`, as every service
     * that uses Kafka does. Boot's connection details exist wherever spring-kafka is on the classpath, pointing at
     * localhost by default, so they alone do not tell.
     */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(name = [HEALTH_INDICATOR, "org.apache.kafka.clients.admin.Admin", KAFKA_CONNECTION_DETAILS])
    @ConditionalOnProperty("spring.kafka.bootstrap-servers")
    @ConditionalOnBean(type = [KAFKA_CONNECTION_DETAILS])
    @EnableConfigurationProperties(KafkaProperties::class)
    class KafkaHealth {
        @Bean
        @ConditionalOnMissingBean(name = ["kafkaHealthIndicator"])
        fun kafkaHealthIndicator(
            properties: KafkaProperties,
            connectionDetails: KafkaConnectionDetails,
        ): KafkaHealthIndicator =
            KafkaHealthIndicator(
                Admin.create(
                    KafkaConfigBuilder
                        .of(properties)
                        .admin()
                        .withConnectionDetails(connectionDetails)
                        .build(),
                ),
            )
    }

    /** Redis's health, one member per configured role. */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(name = [HEALTH_INDICATOR, "io.lettuce.core.api.StatefulRedisConnection"])
    @Conditional(RedisAutoConfiguration.AnyRoleConfigured::class)
    class RedisHealth {
        @Bean
        @ConditionalOnMissingBean(name = ["redisHealthContributor"])
        fun redisHealthContributor(
            @Redis(RedisRole.STATE) state: ObjectProvider<StatefulRedisConnection<String, String>>,
            @Redis(RedisRole.CACHE) cache: ObjectProvider<StatefulRedisConnection<String, String>>,
        ): CompositeHealthContributor =
            redisHealthContributor(
                listOfNotNull(
                    state.ifAvailable?.let { RedisRole.STATE to it },
                    cache.ifAvailable?.let { RedisRole.CACHE to it },
                ).toMap(),
            )
    }

    /** The database's health over JDBC, in a servlet service with a `DataSource`, which then also wins over R2DBC. */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(name = [HEALTH_INDICATOR])
    @ConditionalOnBean(DataSource::class)
    class JdbcDatabaseHealth {
        @Bean
        @ConditionalOnMissingBean(name = [DATABASE_HEALTH_INDICATOR])
        fun databaseHealthIndicator(dataSource: DataSource): JdbcHealthIndicator = JdbcHealthIndicator(dataSource)
    }

    /** The database's health over R2DBC, in a service without a `DataSource`. */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(name = [HEALTH_INDICATOR, "io.r2dbc.spi.ConnectionFactory"])
    @ConditionalOnBean(type = ["io.r2dbc.spi.ConnectionFactory"])
    @ConditionalOnMissingBean(DataSource::class)
    class R2dbcDatabaseHealth {
        @Bean
        @ConditionalOnMissingBean(name = [DATABASE_HEALTH_INDICATOR])
        fun databaseHealthIndicator(connections: ConnectionFactory): R2dbcHealthIndicator = R2dbcHealthIndicator(connections)
    }

    private companion object {
        const val HEALTH_INDICATOR = "org.springframework.boot.health.contributor.HealthIndicator"
        const val KAFKA_CONNECTION_DETAILS = "org.springframework.boot.kafka.autoconfigure.KafkaConnectionDetails"
        const val DATABASE_HEALTH_INDICATOR = "databaseHealthIndicator"
    }
}
