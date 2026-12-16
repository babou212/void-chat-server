package org.voidchat.common.observability

import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.extension.ExtendWith
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.system.CapturedOutput
import org.springframework.boot.test.system.OutputCaptureExtension
import org.springframework.test.web.reactive.server.WebTestClient
import org.voidchat.common.chassis.ChassisWebTest
import org.voidchat.common.chassis.Note
import org.voidchat.common.chassis.bodyText
import org.voidchat.common.testing.TestIssuer
import org.voidchat.common.testing.eventuallyFound
import org.voidchat.common.web.REQUEST_ID_HEADER
import org.voidchat.protocol.ProtocolJson
import java.util.UUID
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.time.Duration.Companion.seconds

/** The context of a log line: what a REST handler logs names its request, its caller and its trace, as JSON. */
@ExtendWith(OutputCaptureExtension::class)
class LogContextTest
    @Autowired
    constructor(
        private val client: WebTestClient,
    ) : ChassisWebTest() {
        @Test
        fun `a log line written in a REST handler is JSON with the request id, the user id and the trace id`(output: CapturedOutput) =
            runBlocking<Unit> {
                val line = "log context ${UUID.randomUUID()}"
                val requestId = "log-context-${UUID.randomUUID()}"

                val handledIn =
                    client
                        .get()
                        .uri { it.path("/api/v1/log").queryParam("line", line).build() }
                        .headers { headers ->
                            headers.setBearerAuth(TestIssuer.shared.token(USER_ID))
                            headers.set(REQUEST_ID_HEADER, requestId)
                        }.exchange()
                        .expectStatus()
                        .isOk
                        .bodyText()
                        .let { ProtocolJson.decodeFromString(Note.serializer(), it).text }

                val logged = assertNotNull(eventuallyFound(5.seconds) { output.out.lines().find { line in it } }, "The line was not logged")
                val json = Json.parseToJsonElement(logged).jsonObject
                val trace = assertNotNull(parseTraceParent(handledIn).getOrNull(), "The handler ran outside a span: '$handledIn'")
                assertEquals(requestId, json.text("requestId"), logged)
                assertEquals(USER_ID.toString(), json.text("userId"), logged)
                assertEquals(trace.traceId, json.text("traceId"), logged)
                assertEquals(trace.spanId, json.text("spanId"), logged)
            }

        private fun JsonObject.text(key: String): String? = get(key)?.jsonPrimitive?.content

        private companion object {
            const val USER_ID = 4_194_304L
        }
    }
