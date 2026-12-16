package org.voidchat.common.web

import org.springframework.boot.SpringApplication
import org.springframework.core.env.MapPropertySource
import org.springframework.core.env.StandardEnvironment
import org.voidchat.common.web.ServletDefaultsEnvironmentPostProcessor.Companion.GRPC_SERVLET_PROPERTY
import org.voidchat.common.web.ServletDefaultsEnvironmentPostProcessor.Companion.PROPERTY_SOURCE
import org.voidchat.common.web.ServletDefaultsEnvironmentPostProcessor.Companion.VIRTUAL_THREADS_PROPERTY
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNull

class ServletDefaultsTest {
    @Test
    fun `a servlet service gets virtual threads and gRPC on its own Netty server, a reactive one nothing`() {
        assertEquals(
            mapOf<String, Any>(VIRTUAL_THREADS_PROPERTY to "true", GRPC_SERVLET_PROPERTY to "false"),
            servletDefaults(servlet = true),
        )
        assertEquals(emptyMap(), servletDefaults(servlet = false))
    }

    @Test
    fun `the default sits below a service's own configuration`() {
        val bare = StandardEnvironment()
        val configured =
            StandardEnvironment().apply {
                propertySources.addLast(MapPropertySource("application.yaml", mapOf(VIRTUAL_THREADS_PROPERTY to "false")))
            }

        listOf(bare, configured).forEach { addServletDefaults(it, servlet = true) }

        assertEquals(listOf("true", "false"), listOf(bare, configured).map { it.getProperty(VIRTUAL_THREADS_PROPERTY) })
    }

    @Test
    fun `without DispatcherServlet on the classpath the post-processor adds nothing`() {
        // common's tests run a reactive stack: Spring MVC is not on their classpath.
        val environment = StandardEnvironment()

        ServletDefaultsEnvironmentPostProcessor().postProcessEnvironment(environment, SpringApplication())

        assertNull(environment.getProperty(VIRTUAL_THREADS_PROPERTY))
        assertFalse(environment.propertySources.contains(PROPERTY_SOURCE))
    }
}
