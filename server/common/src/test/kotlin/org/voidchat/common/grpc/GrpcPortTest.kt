package org.voidchat.common.grpc

import org.junit.jupiter.api.Test
import org.springframework.boot.SpringApplication
import org.springframework.core.env.MapPropertySource
import org.springframework.core.env.StandardEnvironment
import org.voidchat.common.grpc.GrpcPortEnvironmentPostProcessor.Companion.GRPC_PORT_PROPERTY
import kotlin.test.assertEquals
import kotlin.test.assertNull

class GrpcPortTest {
    @Test
    fun `the gRPC port is the REST port plus 1000`() {
        assertEquals(9110, grpcPortFor(8110))
    }

    @Test
    fun `a random REST port gives a random gRPC port`() {
        assertEquals(0, grpcPortFor(0))
    }

    @Test
    fun `without a REST port the gRPC port is left to its own default`() {
        assertNull(grpcPortFor(null))
        assertNull(environment(emptyMap()).getProperty(GRPC_PORT_PROPERTY))
    }

    @Test
    fun `the default follows server port`() {
        assertEquals("9110", environment(mapOf("server.port" to "8110")).getProperty(GRPC_PORT_PROPERTY))
    }

    @Test
    fun `a configured gRPC port wins`() {
        assertEquals("7000", environment(mapOf("server.port" to "8110", GRPC_PORT_PROPERTY to "7000")).getProperty(GRPC_PORT_PROPERTY))
    }

    /** An environment with [properties] as the application's configuration, after the post-processor has run. */
    private fun environment(properties: Map<String, Any>): StandardEnvironment =
        StandardEnvironment().apply {
            propertySources.addLast(MapPropertySource("application.yaml", properties))
            GrpcPortEnvironmentPostProcessor().postProcessEnvironment(this, SpringApplication())
        }
}
