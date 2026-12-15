package org.voidchat.common.security

import org.springframework.boot.EnvironmentPostProcessor
import org.springframework.boot.SpringApplication
import org.springframework.core.Ordered
import org.springframework.core.env.ConfigurableEnvironment
import org.springframework.core.env.MapPropertySource

/**
 * Makes [API_AUDIENCE] the audience a service requires of tokens unless it sets
 * `spring.security.oauth2.resourceserver.jwt.audiences` itself. Without it, a service that sets only `jwk-set-uri` and
 * `issuer-uri` would accept a token for any audience, such as a service token.
 *
 * Properties still decide, and the check is still the framework's: Boot adds its audience validator to the decoder it
 * builds when the property is set. The default is the last of the property sources, added after the application's
 * own configuration has loaded, so any value a service sets (in its configuration, the environment, a test) wins.
 *
 * Registered in `META-INF/spring.factories` under `org.springframework.boot.EnvironmentPostProcessor`: Boot 4 moved the
 * interface there from `org.springframework.boot.env`, and the old key is no longer read.
 */
class DefaultAudienceEnvironmentPostProcessor :
    EnvironmentPostProcessor,
    Ordered {
    override fun postProcessEnvironment(
        environment: ConfigurableEnvironment,
        application: SpringApplication,
    ) {
        environment.propertySources.addLast(MapPropertySource(PROPERTY_SOURCE, mapOf(AUDIENCES_PROPERTY to API_AUDIENCE)))
    }

    /** After the post-processor that loads the application's configuration, so this source is added below it. */
    override fun getOrder(): Int = Ordered.LOWEST_PRECEDENCE

    companion object {
        /** The property Boot reads the required audiences from. */
        const val AUDIENCES_PROPERTY = "spring.security.oauth2.resourceserver.jwt.audiences"

        /** The name of the property source that holds the default. */
        const val PROPERTY_SOURCE = "voidchatTokenDefaults"
    }
}
