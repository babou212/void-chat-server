package org.voidchat.common.grpc

import org.springframework.boot.EnvironmentPostProcessor
import org.springframework.boot.SpringApplication
import org.springframework.core.Ordered
import org.springframework.core.env.ConfigurableEnvironment
import org.springframework.core.env.MapPropertySource

/** How far a service's gRPC port is from its REST port. */
const val GRPC_PORT_OFFSET: Int = 1000

/**
 * The gRPC port of a service whose REST port is [restPort]: the REST port plus [GRPC_PORT_OFFSET], 0 (a random port,
 * as in tests) for 0, and none when the REST port is not set or is negative (no web server), so gRPC keeps its own
 * default. Pure.
 */
fun grpcPortFor(restPort: Int?): Int? =
    when {
        restPort == null || restPort < 0 -> null
        restPort == 0 -> 0
        else -> restPort + GRPC_PORT_OFFSET
    }

/**
 * Makes [grpcPortFor] of `server.port` the default of `spring.grpc.server.port`. Like
 * [org.voidchat.common.security.DefaultAudienceEnvironmentPostProcessor], the default is the last property source,
 * added after the application's own configuration has loaded, so a port the service sets anywhere wins.
 *
 * Registered in `META-INF/spring.factories` under `org.springframework.boot.EnvironmentPostProcessor`.
 */
class GrpcPortEnvironmentPostProcessor :
    EnvironmentPostProcessor,
    Ordered {
    override fun postProcessEnvironment(
        environment: ConfigurableEnvironment,
        application: SpringApplication,
    ) {
        grpcPortFor(environment.getProperty(REST_PORT_PROPERTY, Int::class.java))?.let { port ->
            environment.propertySources.addLast(MapPropertySource(PROPERTY_SOURCE, mapOf(GRPC_PORT_PROPERTY to port)))
        }
    }

    /** After the post-processor that loads the application's configuration, so this source is added below it. */
    override fun getOrder(): Int = Ordered.LOWEST_PRECEDENCE

    companion object {
        /** The property Boot reads the REST port from. */
        const val REST_PORT_PROPERTY = "server.port"

        /** The property Spring gRPC reads the server's port from. */
        const val GRPC_PORT_PROPERTY = "spring.grpc.server.port"

        /** The name of the property source that holds the default. */
        const val PROPERTY_SOURCE = "voidchatGrpcPortDefault"
    }
}
