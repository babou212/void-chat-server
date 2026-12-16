package org.voidchat.mvcsample

import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.runApplication
import org.springframework.context.annotation.Bean
import org.springframework.http.HttpMethod
import org.springframework.security.config.Customizer
import org.springframework.security.config.annotation.web.builders.HttpSecurity
import org.voidchat.common.security.PublicRoute
import org.voidchat.common.security.PublicRoutes

/**
 * A service on the servlet chassis: Spring MVC, JDBC and virtual threads, with the security, problem details and
 * request ids every reactive service has. It is what identity will run on (VOID-018), with nothing of identity in it.
 */
@SpringBootApplication
class MvcSampleApplication {
    /** The service's own rule, next to its routes: one route for another scope. */
    @Bean
    fun serviceRoutes(): Customizer<HttpSecurity> =
        Customizer { http ->
            http.authorizeHttpRequests { requests -> requests.requestMatchers("/api/v1/elevated").hasAuthority("SCOPE_elevated") }
        }

    /** The routes the service opens to everyone. */
    @Bean
    fun publicRoutes(): PublicRoutes =
        PublicRoutes(PublicRoute(HttpMethod.GET, "/api/v1/public"), PublicRoute(HttpMethod.GET, "/api/v1/slow"))
}

fun main(args: Array<String>) {
    runApplication<MvcSampleApplication>(*args)
}
