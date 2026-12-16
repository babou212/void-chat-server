package org.voidchat.common.grpc

import io.github.resilience4j.micrometer.tagged.TaggedCircuitBreakerMetrics
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.binder.MeterBinder
import io.micrometer.core.instrument.composite.CompositeMeterRegistry
import io.micrometer.observation.ObservationRegistry
import org.springframework.beans.factory.ObjectProvider
import org.springframework.boot.autoconfigure.AutoConfiguration
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean
import org.springframework.boot.autoconfigure.condition.ConditionalOnBooleanProperty
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.boot.context.properties.EnableConfigurationProperties
import org.springframework.boot.security.oauth2.client.autoconfigure.OAuth2ClientProperties
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.grpc.client.GrpcChannelFactory
import java.time.Clock

/**
 * The client side of the gRPC chassis, for a service that calls others: it has the client registration
 * `spring.security.oauth2.client.registration.internal` (client credentials at identity, provider `identity`).
 * It keeps a service token ([ServiceTokenCache], [ServiceTokenRenewer]) and gives [InternalChannels], with a
 * circuit breaker per target ([CircuitBreakers]).
 */
@AutoConfiguration(
    afterName = [
        "org.springframework.boot.grpc.client.autoconfigure.GrpcClientAutoConfiguration",
        "org.springframework.boot.grpc.client.autoconfigure.CompositeChannelFactoryAutoConfiguration",
        "org.springframework.boot.grpc.test.autoconfigure.TestGrpcTransportAutoConfiguration",
    ],
)
@ConditionalOnClass(
    name = [
        "org.springframework.grpc.client.GrpcChannelFactory",
        "io.github.resilience4j.circuitbreaker.CircuitBreaker",
        "org.springframework.security.oauth2.client.AuthorizedClientServiceOAuth2AuthorizedClientManager",
        "org.springframework.boot.security.oauth2.client.autoconfigure.OAuth2ClientProperties",
    ],
)
@ConditionalOnBooleanProperty("spring.grpc.client.enabled", matchIfMissing = true)
@ConditionalOnProperty("spring.security.oauth2.client.registration.$INTERNAL_REGISTRATION.client-id")
@EnableConfigurationProperties(GrpcClientProperties::class, OAuth2ClientProperties::class)
class GrpcClientAutoConfiguration {
    @Bean
    @ConditionalOnMissingBean
    fun serviceTokenCache(): ServiceTokenCache = ServiceTokenCache()

    /** Renews the service token from the start, without waiting for identity. */
    @Bean
    @ConditionalOnMissingBean
    fun serviceTokenRenewer(
        tokens: ServiceTokenCache,
        settings: GrpcClientProperties,
        oauth2Client: OAuth2ClientProperties,
        clock: ObjectProvider<Clock>,
        meterRegistry: ObjectProvider<MeterRegistry>,
        observationRegistry: ObjectProvider<ObservationRegistry>,
    ): ServiceTokenRenewer {
        val time = clock.getIfUnique { Clock.systemUTC() }
        return ServiceTokenRenewer(
            tokens = tokens,
            source = AuthorizedClientTokenSource(internalClientRegistration(oauth2Client), settings.token.requestTimeout, time),
            renewal = settings.token,
            clock = time,
            telemetry =
                ServiceTokenTelemetry(
                    meterRegistry.getIfUnique { CompositeMeterRegistry() },
                    observationRegistry.getIfUnique { ObservationRegistry.NOOP },
                    tokens,
                    time,
                ),
        )
    }

    @Bean
    @ConditionalOnMissingBean
    fun circuitBreakers(settings: GrpcClientProperties): CircuitBreakers = CircuitBreakers.of(settings.circuitBreaker)

    @Bean
    @ConditionalOnMissingBean
    @ConditionalOnBean(GrpcChannelFactory::class)
    fun internalChannels(
        channels: GrpcChannelFactory,
        tokens: ServiceTokenCache,
        breakers: CircuitBreakers,
        settings: GrpcClientProperties,
        clock: ObjectProvider<Clock>,
    ): InternalChannels = InternalChannels(channels, tokens, breakers, settings, clock.getIfUnique { Clock.systemUTC() })

    /** The breakers' state and calls as metrics (`resilience4j.circuitbreaker.*`, tagged by target name). */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(name = ["io.github.resilience4j.micrometer.tagged.TaggedCircuitBreakerMetrics"])
    class CircuitBreakerMetricsConfiguration {
        @Bean
        @ConditionalOnMissingBean(name = ["circuitBreakerMetrics"])
        fun circuitBreakerMetrics(breakers: CircuitBreakers): MeterBinder =
            TaggedCircuitBreakerMetrics.ofCircuitBreakerRegistry(breakers.registry)
    }
}
