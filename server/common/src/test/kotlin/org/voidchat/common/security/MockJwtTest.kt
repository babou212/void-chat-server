package org.voidchat.common.security

import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.webtestclient.autoconfigure.AutoConfigureWebTestClient
import org.springframework.security.test.web.reactive.server.SecurityMockServerConfigurers.mockJwt
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.springframework.test.web.reactive.server.WebTestClient
import org.voidchat.common.chassis.ChassisTestApplication
import org.voidchat.common.chassis.bodyText
import org.voidchat.common.testing.TestIssuer
import kotlin.test.assertEquals

/** A handler test as a service writes one: no real token, just spring-security-test's mockJwt() against the chassis. */
@SpringBootTest(classes = [ChassisTestApplication::class], webEnvironment = SpringBootTest.WebEnvironment.MOCK)
@AutoConfigureWebTestClient
class MockJwtTest
    @Autowired
    constructor(
        private val client: WebTestClient,
    ) {
        @Test
        fun `a handler test authenticates with mockJwt`() {
            val body =
                client
                    .mutateWith(mockJwt().jwt { it.subject("5").claim("scope", listOf("api")).claim("bot", true) })
                    .get()
                    .uri("/api/v1/me")
                    .exchange()
                    .expectStatus()
                    .isOk
                    .bodyText()

            assertEquals("""{"user_id":"5","login_session":null,"scopes":["api"],"verified":false,"mfa":false,"bot":true}""", body)
        }

        @Test
        fun `a mockJwt without the scope api is refused`() {
            client
                .mutateWith(mockJwt().jwt { it.subject("5").claim("scope", listOf("elevated")) })
                .get()
                .uri("/api/v1/plain")
                .exchange()
                .expectStatus()
                .isForbidden
        }

        companion object {
            @DynamicPropertySource
            @JvmStatic
            fun issuer(registry: DynamicPropertyRegistry) = TestIssuer.shared.register(registry)
        }
    }
