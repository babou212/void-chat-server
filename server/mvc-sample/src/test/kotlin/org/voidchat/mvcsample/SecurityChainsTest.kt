package org.voidchat.mvcsample

import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.test.web.server.LocalServerPort
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.voidchat.common.testing.TestIssuer
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import kotlin.test.Test
import kotlin.test.assertEquals

/**
 * The chains the servlet chassis adds around the API's (which the chassis contract covers): the actuator's, with
 * health open to the cluster and the rest refused, token or not; and the last one, which closes every other path as
 * the API is closed.
 */
@SpringBootTest(classes = [MvcSampleApplication::class], webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class SecurityChainsTest
    @Autowired
    constructor(
        @LocalServerPort port: Int,
    ) {
        private val baseUrl = "http://localhost:$port"

        @Test
        fun `health and its probes are open to everyone`() {
            val statuses =
                listOf(
                    "/actuator/health",
                    "/actuator/health/liveness",
                    "/actuator/health/readiness",
                ).map { get(it).statusCode() }

            assertEquals(listOf(200, 200, 200), statuses)
        }

        @Test
        fun `another actuator path is 403 forbidden, even with a token`() {
            val token = TestIssuer.shared.token(USER_ID)
            val responses = listOf(get("/actuator/env"), get("/actuator/env", token))

            assertEquals(listOf(403, 403), responses.map { it.statusCode() })
            assertEquals(
                listOf("forbidden", "forbidden"),
                responses.map { body(it)["code"]?.jsonPrimitive?.content },
            )
        }

        @Test
        fun `a path outside the API needs a token with the scope api, as the API does`() {
            val withoutToken = get("/elsewhere")
            val withToken = get("/elsewhere", TestIssuer.shared.token(USER_ID))
            val withoutScope = get("/elsewhere", TestIssuer.shared.token(USER_ID, scopes = emptyList()))

            assertEquals(listOf(401, 404, 403), listOf(withoutToken, withToken, withoutScope).map { it.statusCode() })
            assertEquals(
                listOf("unauthenticated", "not_found", "insufficient_scope"),
                listOf(withoutToken, withToken, withoutScope).map { body(it)["code"]?.jsonPrimitive?.content },
            )
        }

        private fun get(
            path: String,
            token: String? = null,
        ): HttpResponse<String> =
            HttpRequest
                .newBuilder(URI.create(baseUrl + path))
                .let { request -> token?.let { request.header("Authorization", "Bearer $it") } ?: request }
                .build()
                .let { CLIENT.send(it, HttpResponse.BodyHandlers.ofString()) }

        private fun body(response: HttpResponse<String>): JsonObject = Json.parseToJsonElement(response.body()).jsonObject

        companion object {
            private val CLIENT: HttpClient = HttpClient.newHttpClient()
            private const val USER_ID = 42L

            @DynamicPropertySource
            @JvmStatic
            fun infra(registry: DynamicPropertyRegistry) {
                registerInfra(registry)
                TestIssuer.shared.register(registry)
            }
        }
    }
