package org.voidchat.common.outbox

import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.observation.DefaultMeterObservationHandler
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import io.micrometer.observation.ObservationRegistry
import org.springframework.boot.SpringBootConfiguration
import org.springframework.boot.autoconfigure.EnableAutoConfiguration
import org.springframework.context.annotation.Bean

/**
 * The smallest service with a database and Kafka: Boot's auto-configuration and server/common's, plus meter and
 * observation registries (actuator provides them in a service) so the tests can see the relay's telemetry.
 */
@SpringBootConfiguration
@EnableAutoConfiguration
class OutboxTestApplication {
    @Bean
    fun meterRegistry(): MeterRegistry = SimpleMeterRegistry()

    @Bean
    fun observationRegistry(meters: MeterRegistry): ObservationRegistry =
        ObservationRegistry.create().also { it.observationConfig().observationHandler(DefaultMeterObservationHandler(meters)) }
}
