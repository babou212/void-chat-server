package org.voidchat.common.web

import org.springframework.boot.EnvironmentPostProcessor
import org.springframework.boot.SpringApplication
import org.springframework.core.Ordered
import org.springframework.core.env.ConfigurableEnvironment
import org.springframework.core.env.MapPropertySource
import org.springframework.util.ClassUtils

/**
 * Defaults for a servlet service (identity, VOID-103), below everything the service configures itself:
 *
 * - virtual threads on (`spring.threads.virtual.enabled`). Tomcat then serves each request on a virtual thread, so
 *   requests waiting on the database hold no platform thread and the health check still answers while they wait;
 * - gRPC on a Netty server of its own (`spring.grpc.server.servlet.enabled` false), on the REST port + 1000 as in
 *   every service, never through Tomcat: in a servlet application Spring gRPC would otherwise serve gRPC from the
 *   servlet container, on the REST port, as soon as its servlet support is on the classpath.
 *
 * Reactive services get nothing from it: it applies only when Spring MVC's `DispatcherServlet` is on the classpath.
 *
 * The defaults are the last of the property sources, added after the application's own configuration has loaded, so
 * any value a service sets (in its configuration, the environment, a test) wins. Registered in
 * `META-INF/spring.factories` under `org.springframework.boot.EnvironmentPostProcessor`.
 */
class ServletDefaultsEnvironmentPostProcessor :
    EnvironmentPostProcessor,
    Ordered {
    override fun postProcessEnvironment(
        environment: ConfigurableEnvironment,
        application: SpringApplication,
    ) {
        addServletDefaults(environment, servlet = ClassUtils.isPresent(DISPATCHER_SERVLET, application.classLoader))
    }

    /** After the post-processor that loads the application's configuration, so this source is added below it. */
    override fun getOrder(): Int = Ordered.LOWEST_PRECEDENCE

    companion object {
        /** The property that turns on virtual threads for Tomcat and Spring's executors. */
        const val VIRTUAL_THREADS_PROPERTY = "spring.threads.virtual.enabled"

        /** The property that makes Spring gRPC serve from the servlet container instead of a Netty server of its own. */
        const val GRPC_SERVLET_PROPERTY = "spring.grpc.server.servlet.enabled"

        /** The name of the property source that holds the defaults. */
        const val PROPERTY_SOURCE = "voidchatServletDefaults"

        /** Spring MVC's front controller, whose presence makes a servlet service. */
        const val DISPATCHER_SERVLET = "org.springframework.web.servlet.DispatcherServlet"
    }
}

/** The defaults of a service: virtual threads on and gRPC off the servlet container when it is a [servlet] one, nothing otherwise. Pure. */
fun servletDefaults(servlet: Boolean): Map<String, Any> =
    if (servlet) {
        mapOf(
            ServletDefaultsEnvironmentPostProcessor.VIRTUAL_THREADS_PROPERTY to "true",
            ServletDefaultsEnvironmentPostProcessor.GRPC_SERVLET_PROPERTY to "false",
        )
    } else {
        emptyMap()
    }

/** Adds [servletDefaults] to [environment] as its last property source, when there are any. */
fun addServletDefaults(
    environment: ConfigurableEnvironment,
    servlet: Boolean,
) {
    servletDefaults(servlet)
        .takeIf { it.isNotEmpty() }
        ?.let { environment.propertySources.addLast(MapPropertySource(ServletDefaultsEnvironmentPostProcessor.PROPERTY_SOURCE, it)) }
}
