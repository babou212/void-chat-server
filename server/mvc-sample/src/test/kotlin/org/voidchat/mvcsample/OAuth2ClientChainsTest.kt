package org.voidchat.mvcsample

import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.test.web.server.LocalServerPort
import org.springframework.context.ApplicationContext
import org.springframework.security.web.SecurityFilterChain
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.voidchat.common.security.ServletResourceServerAutoConfiguration
import org.voidchat.common.testing.StubTokenEndpoint
import org.voidchat.common.testing.TestIssuer
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import kotlin.test.Test
import kotlin.test.assertEquals

/**
 * A servlet service that calls others over gRPC is an OAuth2 client of identity, with the registration `internal`.
 * Boot's OAuth2 client auto-configuration would then add a login chain that takes every request; the chassis' chains
 * are declared first, so Boot's backs off and the service keeps its bearer-token rules.
 */
@SpringBootTest(classes = [MvcSampleApplication::class], webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class OAuth2ClientChainsTest
    @Autowired
    constructor(
        @LocalServerPort port: Int,
        private val context: ApplicationContext,
    ) {
        private val baseUrl = "http://localhost:$port"

        @Test
        fun `a service with the internal client registration has the chassis' chains and no login chain`() {
            assertEquals(
                setOf(
                    ServletResourceServerAutoConfiguration.ACTUATOR_CHAIN,
                    ServletResourceServerAutoConfiguration.API_CHAIN,
                    ServletResourceServerAutoConfiguration.DEFAULT_CHAIN,
                ),
                context.getBeansOfType(SecurityFilterChain::class.java).keys,
            )
        }

        @Test
        fun `a request without a token is 401 with the bearer challenge, not a redirect to a login page`() {
            val responses = listOf("/api/v1/me", "/elsewhere").map { path -> get(path) }

            assertEquals(listOf(401, 401), responses.map { it.statusCode() })
            assertEquals(listOf("Bearer", "Bearer"), responses.map { it.headers().firstValue("WWW-Authenticate").orElse(null) })
        }

        private fun get(path: String): HttpResponse<String> =
            CLIENT.send(HttpRequest.newBuilder(URI.create(baseUrl + path)).build(), HttpResponse.BodyHandlers.ofString())

        companion object {
            private val CLIENT: HttpClient = HttpClient.newBuilder().followRedirects(HttpClient.Redirect.NEVER).build()

            /** Identity's token endpoint; nothing here asks it for a token. */
            private val identity: StubTokenEndpoint by lazy { StubTokenEndpoint.start() }

            @DynamicPropertySource
            @JvmStatic
            fun infra(registry: DynamicPropertyRegistry) {
                registerInfra(registry)
                TestIssuer.shared.register(registry)
                identity.register(registry)
            }
        }
    }
