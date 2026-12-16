package org.voidchat.common.observability

import org.springframework.boot.EnvironmentPostProcessor
import org.springframework.boot.SpringApplication
import org.springframework.core.Ordered
import org.springframework.core.env.ConfigurableEnvironment
import org.springframework.core.env.MapPropertySource

/**
 * Observability defaults for every service ([observabilityDefaults]), below everything the service configures itself,
 * so that traces, metrics, logs and health work alike everywhere without per-service configuration.
 *
 * The defaults are the last of the property sources, added after the application's own configuration has loaded, so
 * any value a service sets (in its configuration, the environment, a test) wins. Registered in
 * `META-INF/spring.factories` under `org.springframework.boot.EnvironmentPostProcessor`.
 */
class ObservabilityDefaultsEnvironmentPostProcessor :
    EnvironmentPostProcessor,
    Ordered {
    override fun postProcessEnvironment(
        environment: ConfigurableEnvironment,
        application: SpringApplication,
    ) = addObservabilityDefaults(environment)

    /** After the post-processor that loads the application's configuration, so this source is added below it. */
    override fun getOrder(): Int = Ordered.LOWEST_PRECEDENCE

    companion object {
        /**
         * Switches the export of spans over OTLP on. Off by default, so that a service running without the
         * `observability` compose profile does not log a failed export every few seconds.
         */
        const val EXPORT_PROPERTY = "voidchat.observability.export"

        /** Where spans go when exported: the OpenTelemetry collector of deploy/compose.yaml's `observability` profile. */
        const val DEFAULT_TRACES_ENDPOINT = "http://localhost:4318/v1/traces"

        /** The name of the property source that holds the defaults. */
        const val PROPERTY_SOURCE = "voidchatObservabilityDefaults"
    }
}

/**
 * The observability defaults of every service. Pure.
 *
 * - Tracing: every trace sampled; spans exported over OTLP/HTTP to the local collector, only when
 *   [ObservabilityDefaultsEnvironmentPostProcessor.EXPORT_PROPERTY] is true. Metrics are scraped, not pushed:
 *   the OTLP meter registry that comes with the OpenTelemetry starter is off.
 * - The actuator exposes `health` and `prometheus` over HTTP.
 * - Health: the liveness and readiness probes, readiness covering the chassis' `database`, `kafka` and `redis`
 *   indicators, each where the service has that store. Group membership is not validated, so a service without one
 *   of them still starts. Boot's own database indicators are off: they have no timeout, so a database that hangs
 *   would hang the probe rather than fail it; the chassis' `database` indicator replaces them.
 * - Logs: JSON on the console (Boot's structured logging, Elastic Common Schema), with `traceId`, `spanId`,
 *   `requestId` and `userId` from the logging context (MDC).
 * - Reactor restores thread-local context (the current observation, the MDC) on every thread a request moves to.
 */
fun observabilityDefaults(): Map<String, Any> =
    mapOf(
        "management.tracing.sampling.probability" to "1.0",
        "management.opentelemetry.tracing.export.otlp.endpoint" to ObservabilityDefaultsEnvironmentPostProcessor.DEFAULT_TRACES_ENDPOINT,
        "management.tracing.export.otlp.enabled" to "\${${ObservabilityDefaultsEnvironmentPostProcessor.EXPORT_PROPERTY}:false}",
        "management.otlp.metrics.export.enabled" to "false",
        "management.endpoints.web.exposure.include" to "health,prometheus",
        "management.endpoint.health.probes.enabled" to "true",
        "management.endpoint.health.group.readiness.include" to "readinessState,database,kafka,redis",
        "management.endpoint.health.validate-group-membership" to "false",
        "management.health.r2dbc.enabled" to "false",
        "management.health.db.enabled" to "false",
        "logging.structured.format.console" to "ecs",
        "spring.reactor.context-propagation" to "auto",
    )

/** Adds [observabilityDefaults] to [environment] as its last property source. */
fun addObservabilityDefaults(environment: ConfigurableEnvironment) =
    environment.propertySources.addLast(
        MapPropertySource(ObservabilityDefaultsEnvironmentPostProcessor.PROPERTY_SOURCE, observabilityDefaults()),
    )
