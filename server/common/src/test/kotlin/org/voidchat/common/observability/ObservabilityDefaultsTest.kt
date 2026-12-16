package org.voidchat.common.observability

import org.springframework.core.env.MapPropertySource
import org.springframework.core.env.StandardEnvironment
import org.voidchat.common.observability.ObservabilityDefaultsEnvironmentPostProcessor.Companion.EXPORT_PROPERTY
import kotlin.test.Test
import kotlin.test.assertEquals

class ObservabilityDefaultsTest {
    @Test
    fun `every trace is sampled, health and prometheus are exposed, and readiness covers the stores a service has`() {
        val defaults = observabilityDefaults()

        assertEquals("1.0", defaults["management.tracing.sampling.probability"])
        assertEquals("health,prometheus", defaults["management.endpoints.web.exposure.include"])
        assertEquals("true", defaults["management.endpoint.health.probes.enabled"])
        assertEquals("readinessState,database,kafka,redis", defaults["management.endpoint.health.group.readiness.include"])
        assertEquals("false", defaults["management.endpoint.health.validate-group-membership"])
        assertEquals("ecs", defaults["logging.structured.format.console"])
        assertEquals("auto", defaults["spring.reactor.context-propagation"])
    }

    @Test
    fun `spans are exported to the local collector only when voidchat_observability_export is true`() {
        val plain = environment()
        val exporting = environment(EXPORT_PROPERTY to "true")

        listOf(plain, exporting).forEach(::addObservabilityDefaults)

        assertEquals(listOf(false, true), listOf(plain, exporting).map { it.getProperty(OTLP_EXPORT, Boolean::class.java) })
        assertEquals("http://localhost:4318/v1/traces", plain.getProperty(OTLP_ENDPOINT))
        assertEquals(false, plain.getProperty("management.otlp.metrics.export.enabled", Boolean::class.java))
    }

    @Test
    fun `a service's own settings win over the defaults`() {
        val configured = environment("management.tracing.sampling.probability" to "0.1", OTLP_ENDPOINT to "http://collector:4318/v1/traces")

        addObservabilityDefaults(configured)

        assertEquals("0.1", configured.getProperty("management.tracing.sampling.probability"))
        assertEquals("http://collector:4318/v1/traces", configured.getProperty(OTLP_ENDPOINT))
    }

    private fun environment(vararg properties: Pair<String, String>): StandardEnvironment =
        StandardEnvironment().apply { propertySources.addLast(MapPropertySource("application.yaml", mapOf(*properties))) }

    private companion object {
        const val OTLP_EXPORT = "management.tracing.export.otlp.enabled"
        const val OTLP_ENDPOINT = "management.opentelemetry.tracing.export.otlp.endpoint"
    }
}
