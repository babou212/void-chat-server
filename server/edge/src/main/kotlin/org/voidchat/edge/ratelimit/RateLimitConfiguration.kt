package org.voidchat.edge.ratelimit

import arrow.core.getOrElse
import io.lettuce.core.api.StatefulRedisConnection
import io.micrometer.core.instrument.MeterRegistry
import org.springframework.beans.factory.ObjectProvider
import org.springframework.boot.context.properties.ConfigurationPropertiesBinding
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.core.convert.converter.Converter
import org.voidchat.common.redis.Redis
import org.voidchat.common.redis.RedisRole
import org.voidchat.edge.EdgeProperties
import java.time.Clock

/** The rate limits' beans: the validated limits, the limiter (Redis, with memory to fall back on) and its metrics. */
@Configuration(proxyBeanMethods = false)
class RateLimitConfiguration {
    /** `voidchat.edge.rate-limits`, validated; edge does not start when a bucket is invalid ([validateBuckets]). */
    @Bean
    fun rateLimits(properties: EdgeProperties): RateLimits =
        rateLimitsOf(properties.rateLimits).getOrElse { problems -> throw IllegalStateException(describe(problems)) }

    @Bean
    fun rateLimitTelemetry(meters: ObjectProvider<MeterRegistry>): RateLimitTelemetry =
        meters.getIfAvailable()?.let(::MicrometerRateLimitTelemetry) ?: RateLimitTelemetry.NONE

    /** Buckets in the state Redis, shared by every instance, and in memory while Redis cannot be reached. */
    @Bean
    fun rateLimiter(
        @Redis(RedisRole.STATE) connection: StatefulRedisConnection<String, String>,
        telemetry: RateLimitTelemetry,
        clock: ObjectProvider<Clock>,
    ): RateLimiter =
        FallbackRateLimiter(
            RedisRateLimiter(connection),
            InMemoryRateLimiter(
                clock.getIfAvailable {
                    Clock.systemUTC()
                },
            ),
            telemetry,
        )

    companion object {
        /** Reads rates such as `5/5s` in `voidchat.edge.rate-limits`. Static, as binding needs it before this class. */
        @JvmStatic
        @Bean
        @ConfigurationPropertiesBinding
        fun rateConverter(): Converter<String, Rate> = RateConverter()
    }
}

/** [parseRate] as a Spring converter, for binding. */
class RateConverter : Converter<String, Rate> {
    override fun convert(source: String): Rate = parseRate(source).getOrElse { throw IllegalArgumentException(it.describe()) }
}
