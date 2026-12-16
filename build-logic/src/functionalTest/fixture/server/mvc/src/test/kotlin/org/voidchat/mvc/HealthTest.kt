package org.voidchat.mvc

import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.test.web.server.LocalServerPort
import org.springframework.context.ApplicationContext
import org.springframework.web.context.WebApplicationContext
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertIs

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class HealthTest
    @Autowired
    constructor(
        private val context: ApplicationContext,
        @LocalServerPort private val port: Int,
    ) {
        @Test
        fun `the servlet application's health endpoint is up`() {
            val response =
                HttpClient.newHttpClient().use { client ->
                    client.send(
                        HttpRequest.newBuilder(URI.create("http://localhost:$port/actuator/health")).build(),
                        HttpResponse.BodyHandlers.ofString(),
                    )
                }

            assertIs<WebApplicationContext>(context)
            assertEquals(200, response.statusCode())
            assertContains(response.body(), "\"UP\"")
        }
    }
