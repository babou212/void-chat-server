package org.voidchat.mvcsample

import kotlinx.serialization.json.Json
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.test.web.server.LocalServerPort
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.voidchat.common.web.REQUEST_ID_HEADER
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/**
 * What the servlet container reports as an error, outside any handler, is a problem too: here a request Spring
 * Security's firewall rejects before any chain or handler sees it, which the container then forwards to `/error`.
 */
@SpringBootTest(classes = [MvcSampleApplication::class], webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class ContainerErrorTest
    @Autowired
    constructor(
        @LocalServerPort port: Int,
    ) {
        private val baseUrl = "http://localhost:$port"

        @Test
        fun `a request the firewall rejects is a 400 bad_request problem with its request id`() {
            val path = "/api/v1/public;evil"

            val response =
                CLIENT.send(
                    HttpRequest.newBuilder(URI.create(baseUrl + path)).header(REQUEST_ID_HEADER, "edge-7").build(),
                    HttpResponse.BodyHandlers.ofString(),
                )

            assertEquals(400, response.statusCode())
            assertTrue(
                response
                    .headers()
                    .firstValue("Content-Type")
                    .orElse("")
                    .startsWith("application/problem+json"),
            )
            assertEquals("edge-7", response.headers().firstValue(REQUEST_ID_HEADER).orElse(null))
            val body = Json.parseToJsonElement(response.body()).jsonObject
            assertEquals(
                listOf("bad_request", path),
                listOf("code", "instance").map { body[it]?.jsonPrimitive?.content },
            )
        }

        companion object {
            private val CLIENT: HttpClient = HttpClient.newHttpClient()

            @DynamicPropertySource
            @JvmStatic
            fun infra(registry: DynamicPropertyRegistry) = registerInfra(registry)
        }
    }
