package org.voidchat.common.redis

import io.lettuce.core.RedisClient
import io.lettuce.core.RedisURI
import io.lettuce.core.api.StatefulRedisConnection
import io.lettuce.core.resource.ClientResources
import io.lettuce.core.resource.DefaultClientResources
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.observation.ObservationRegistry
import org.springframework.beans.factory.ObjectProvider
import org.springframework.boot.autoconfigure.AutoConfiguration
import org.springframework.boot.autoconfigure.condition.AnyNestedCondition
import org.springframework.boot.autoconfigure.condition.ConditionalOnBooleanProperty
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.boot.context.properties.EnableConfigurationProperties
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Conditional
import org.springframework.context.annotation.Configuration
import org.springframework.context.annotation.ConfigurationCondition
import org.voidchat.common.ids.SnowflakeGenerator
import org.voidchat.common.ids.WorkerIdLease
import org.voidchat.common.ids.WorkerIdSource
import java.time.Clock

/**
 * Redis for services that put Lettuce on their classpath: a client and a connection per [RedisRole], each qualified
 * with [Redis] and made from that role's URL in [RedisRoleProperties], and on the state role [RedisLeases], a
 * [WorkerIdLease] and a [SnowflakeGenerator]. A role without a URL gets no beans. A service that makes no ids sets
 * `voidchat.ids.enabled` to false, and gets neither the lease nor the generator, so it takes no worker number.
 * Connections and clients are closed on shutdown, after the worker lease has given its number back.
 */
@AutoConfiguration
@ConditionalOnClass(name = ["io.lettuce.core.RedisClient"])
@EnableConfigurationProperties(RedisRoleProperties::class)
class RedisAutoConfiguration {
    /** Event loops and timers, shared by the clients of both roles. */
    @Bean(destroyMethod = "shutdown")
    @ConditionalOnMissingBean
    @Conditional(AnyRoleConfigured::class)
    fun redisClientResources(): ClientResources = DefaultClientResources.create()

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnProperty(prefix = "voidchat.redis.cache", name = ["url"])
    class Cache {
        @Bean
        @Redis(RedisRole.CACHE)
        fun cacheRedisClient(
            resources: ClientResources,
            properties: RedisRoleProperties,
        ): RedisClient = roleClient(resources, properties, RedisRole.CACHE)

        @Bean
        @Redis(RedisRole.CACHE)
        fun cacheRedisConnection(
            @Redis(RedisRole.CACHE) client: RedisClient,
        ): StatefulRedisConnection<String, String> = client.connect()
    }

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnProperty(prefix = "voidchat.redis.state", name = ["url"])
    class State {
        @Bean
        @Redis(RedisRole.STATE)
        fun stateRedisClient(
            resources: ClientResources,
            properties: RedisRoleProperties,
        ): RedisClient = roleClient(resources, properties, RedisRole.STATE)

        @Bean
        @Redis(RedisRole.STATE)
        fun stateRedisConnection(
            @Redis(RedisRole.STATE) client: RedisClient,
        ): StatefulRedisConnection<String, String> = client.connect()

        @Bean
        @ConditionalOnMissingBean
        fun redisLeases(
            @Redis(RedisRole.STATE) connection: StatefulRedisConnection<String, String>,
        ): RedisLeases = RedisLeases(connection)

        /**
         * Snowflake ids, unless `voidchat.ids.enabled` is false. The lease takes one of the 1,024 worker numbers for the
         * life of the process, renews it, and holds startup for the takeover grace, so a service that makes no ids
         * (fanout, gateway) turns it off.
         */
        @Configuration(proxyBeanMethods = false)
        @ConditionalOnBooleanProperty(name = ["voidchat.ids.enabled"], matchIfMissing = true)
        class Ids {
            @Bean
            @ConditionalOnMissingBean
            fun workerIdLease(
                leases: RedisLeases,
                telemetry: ObjectProvider<LeaseTelemetry>,
            ): WorkerIdLease = WorkerIdLease(leases, telemetry = telemetry.getIfAvailable { LeaseTelemetry.NONE })

            @Bean
            @ConditionalOnMissingBean
            fun snowflakeGenerator(
                workerIds: WorkerIdSource,
                clock: ObjectProvider<Clock>,
            ): SnowflakeGenerator = SnowflakeGenerator(workerIds, clock.getIfAvailable { Clock.systemUTC() })
        }
    }

    /** Metrics and spans for lease upkeep, when Micrometer is there; without it upkeep is not reported. */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(name = ["io.micrometer.core.instrument.MeterRegistry"])
    class Telemetry {
        @Bean
        @ConditionalOnMissingBean
        fun leaseTelemetry(
            meters: ObjectProvider<MeterRegistry>,
            observations: ObjectProvider<ObservationRegistry>,
        ): LeaseTelemetry = MicrometerLeaseTelemetry(meters.getIfAvailable(), observations.getIfAvailable { ObservationRegistry.NOOP })
    }

    /** At least one role has a URL. */
    class AnyRoleConfigured : AnyNestedCondition(ConfigurationCondition.ConfigurationPhase.REGISTER_BEAN) {
        @ConditionalOnProperty(prefix = "voidchat.redis.cache", name = ["url"])
        class CacheConfigured

        @ConditionalOnProperty(prefix = "voidchat.redis.state", name = ["url"])
        class StateConfigured
    }
}

private fun roleClient(
    resources: ClientResources,
    properties: RedisRoleProperties,
    role: RedisRole,
): RedisClient {
    val url = checkNotNull(properties.urlOf(role)) { "voidchat.redis.${role.name.lowercase()}.url is not set" }
    return RedisClient.create(resources, RedisURI.create(url))
}
