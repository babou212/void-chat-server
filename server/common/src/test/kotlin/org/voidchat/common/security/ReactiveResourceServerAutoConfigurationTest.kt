package org.voidchat.common.security

import org.springframework.boot.autoconfigure.AutoConfigurations
import org.springframework.boot.security.autoconfigure.web.reactive.ReactiveWebSecurityAutoConfiguration
import org.springframework.boot.security.oauth2.server.resource.autoconfigure.reactive.ReactiveOAuth2ResourceServerAutoConfiguration
import org.springframework.boot.security.oauth2.server.resource.autoconfigure.web.reactive.ReactiveOAuth2ResourceServerWebSecurityAutoConfiguration
import org.springframework.boot.test.context.runner.ReactiveWebApplicationContextRunner
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.security.config.web.server.ServerHttpSecurity
import org.springframework.security.web.server.SecurityWebFilterChain
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class ReactiveResourceServerAutoConfigurationTest {
    private val runner =
        ReactiveWebApplicationContextRunner().withConfiguration(
            AutoConfigurations.of(
                ReactiveOAuth2ResourceServerAutoConfiguration::class.java,
                ReactiveOAuth2ResourceServerWebSecurityAutoConfiguration::class.java,
                ReactiveWebSecurityAutoConfiguration::class.java,
                TokenValidationAutoConfiguration::class.java,
                ReactiveResourceServerAutoConfiguration::class.java,
            ),
        )

    @Test
    fun `a service with token configuration gets the chassis chain and no other`() {
        runner.withPropertyValues(JWK_SET_URI).run { context ->
            assertTrue(context.containsBean(CHAIN))
            assertEquals(1, context.getBeansOfType(SecurityWebFilterChain::class.java).size)
        }
    }

    @Test
    fun `a service can replace the whole chain`() {
        runner.withPropertyValues(JWK_SET_URI).withUserConfiguration(OwnChain::class.java).run { context ->
            assertFalse(context.containsBean(CHAIN))
            assertEquals(setOf("ownChain"), context.getBeansOfType(SecurityWebFilterChain::class.java).keys)
        }
    }

    @Test
    fun `without token configuration the chassis declares no chain`() {
        runner.run { context -> assertFalse(context.containsBean(CHAIN)) }
    }

    @Configuration(proxyBeanMethods = false)
    class OwnChain {
        @Bean
        fun ownChain(http: ServerHttpSecurity): SecurityWebFilterChain = http.authorizeExchange { it.anyExchange().denyAll() }.build()
    }

    private companion object {
        const val CHAIN = "voidChatSecurityWebFilterChain"
        const val JWK_SET_URI = "spring.security.oauth2.resourceserver.jwt.jwk-set-uri=http://127.0.0.1:1/oauth2/jwks"
    }
}
