package org.voidchat.mvcsample

import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import org.junit.jupiter.api.extension.ExtendWith
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.test.system.CapturedOutput
import org.springframework.boot.test.system.OutputCaptureExtension
import org.springframework.boot.test.web.server.LocalServerPort
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.voidchat.common.observability.parseTraceParent
import org.voidchat.common.testing.TestIssuer
import org.voidchat.common.testing.eventuallyFound
import org.voidchat.common.web.REQUEST_ID_HEADER
import java.net.URI
import java.net.URLEncoder
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.util.UUID
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.time.Duration.Companion.seconds

/** The context of a log line on the servlet stack: what a handler logs names its request, its caller and its trace. */
@ExtendWith(OutputCaptureExtension::class)
@SpringBootTest(classes = [MvcSampleApplication::class], webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class ServletLogContextTest
    @Autowired
    constructor(
        @LocalServerPort port: Int,
    ) {
        private val baseUrl = "http://localhost:$port"

        @Test
        fun `a log line written in a servlet handler is JSON with the request id, the user id and the trace id`(output: CapturedOutput) =
            runBlocking<Unit> {
                val line = "servlet log context ${UUID.randomUUID()}"
                val requestId = "servlet-log-context-${UUID.randomUUID()}"

                val response =
                    CLIENT.send(
                        HttpRequest
                            .newBuilder(URI.create("$baseUrl/api/v1/log?line=${URLEncoder.encode(line, Charsets.UTF_8)}"))
                            .header("Authorization", "Bearer ${TestIssuer.shared.token(USER_ID)}")
                            .header(REQUEST_ID_HEADER, requestId)
                            .build(),
                        HttpResponse.BodyHandlers.ofString(),
                    )

                assertEquals(200, response.statusCode(), response.body())
                val handledIn =
                    Json
                        .parseToJsonElement(response.body())
                        .jsonObject
                        .text("text")
                        .orEmpty()
                val trace = assertNotNull(parseTraceParent(handledIn).getOrNull(), "The handler ran outside a span: '$handledIn'")
                val logged = assertNotNull(eventuallyFound(5.seconds) { output.out.lines().find { line in it } }, "The line was not logged")
                val json = Json.parseToJsonElement(logged).jsonObject
                assertEquals(requestId, json.text("requestId"), logged)
                assertEquals(USER_ID.toString(), json.text("userId"), logged)
                assertEquals(trace.traceId, json.text("traceId"), logged)
                assertEquals(trace.spanId, json.text("spanId"), logged)
            }

        private fun JsonObject.text(key: String): String? = get(key)?.jsonPrimitive?.content

        companion object {
            private val CLIENT: HttpClient = HttpClient.newHttpClient()
            private const val USER_ID = 4_194_304L

            @DynamicPropertySource
            @JvmStatic
            fun infra(registry: DynamicPropertyRegistry) {
                registerInfra(registry)
                TestIssuer.shared.register(registry)
            }
        }
    }
