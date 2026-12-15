package org.voidchat.common.security

import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.SpringApplication
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.webtestclient.autoconfigure.AutoConfigureWebTestClient
import org.springframework.core.env.MapPropertySource
import org.springframework.core.env.StandardEnvironment
import org.springframework.http.HttpHeaders
import org.springframework.http.HttpStatus
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.springframework.test.web.reactive.server.WebTestClient
import org.voidchat.common.chassis.ChassisTestApplication
import org.voidchat.common.chassis.expectProblem
import org.voidchat.common.security.DefaultAudienceEnvironmentPostProcessor.Companion.AUDIENCES_PROPERTY
import org.voidchat.common.testing.TestIssuer
import org.voidchat.common.web.CommonErrorCodes
import kotlin.test.assertEquals

/** A service that sets only where keys come from and who issues tokens: the audience is still checked. */
@SpringBootTest(classes = [ChassisTestApplication::class], webEnvironment = SpringBootTest.WebEnvironment.MOCK)
@AutoConfigureWebTestClient
class DefaultAudienceTest
    @Autowired
    constructor(
        private val client: WebTestClient,
    ) {
        private val issuer = TestIssuer.shared

        @Test
        fun `a token for another audience gets 401 invalid_token`() {
            get(issuer.tokenForAnotherAudience(userId = 1))
                .expectHeader()
                .valueMatches(HttpHeaders.WWW_AUTHENTICATE, """Bearer error="invalid_token".*""")
                .expectProblem(HttpStatus.UNAUTHORIZED, CommonErrorCodes.INVALID_TOKEN)
        }

        @Test
        fun `a token for voidchat-api is accepted`() {
            get(issuer.token(userId = 1)).expectStatus().isOk
        }

        @Test
        fun `the default is voidchat-api, below a service's own configuration`() {
            val bare = StandardEnvironment()
            val configured =
                StandardEnvironment().apply {
                    propertySources.addLast(MapPropertySource("application.yaml", mapOf(AUDIENCES_PROPERTY to "voidchat-internal")))
                }

            listOf(bare, configured).forEach { DefaultAudienceEnvironmentPostProcessor().postProcessEnvironment(it, SpringApplication()) }

            assertEquals(listOf(API_AUDIENCE, "voidchat-internal"), listOf(bare, configured).map { it.getProperty(AUDIENCES_PROPERTY) })
        }

        private fun get(token: String): WebTestClient.ResponseSpec =
            client
                .get()
                .uri("/api/v1/me")
                .headers { it.setBearerAuth(token) }
                .exchange()

        companion object {
            /** [TestIssuer.properties] without the audience. */
            @DynamicPropertySource
            @JvmStatic
            fun issuerWithoutAudience(registry: DynamicPropertyRegistry) =
                (TestIssuer.shared.properties() - AUDIENCES_PROPERTY).forEach { (name, value) -> registry.add(name) { value } }
        }
    }
