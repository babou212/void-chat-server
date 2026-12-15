package org.voidchat.common.web

import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.http.HttpHeaders
import org.springframework.http.HttpStatus
import org.springframework.http.MediaType
import org.springframework.test.web.reactive.server.WebTestClient
import org.voidchat.common.chassis.ChassisTestController
import org.voidchat.common.chassis.ChassisWebTest
import org.voidchat.common.chassis.Page
import org.voidchat.common.chassis.bodyText
import org.voidchat.common.chassis.expectProblem
import org.voidchat.common.testing.TestIssuer
import org.voidchat.protocol.FieldError
import org.voidchat.protocol.ProblemBody
import org.voidchat.protocol.ProtocolJson
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class ProblemDetailsTest
    @Autowired
    constructor(
        private val client: WebTestClient,
    ) : ChassisWebTest() {
        private val token = TestIssuer.shared.token(userId = 99)

        @Test
        fun `a domain error mapped through problem() renders its status, code and detail`() {
            val body = get("/api/v1/things/7").expectProblem(HttpStatus.NOT_FOUND, ChassisTestController.THING_NOT_FOUND)

            assertEquals("There is no thing 7.", body.detail)
            assertEquals("/api/v1/things/7", body.instance)
        }

        @Test
        fun `an uncaught exception renders 500 internal_error with no stack trace`() {
            val response = get("/api/v1/boom")
            val text =
                response
                    .expectHeader()
                    .exists(REQUEST_ID_HEADER)
                    .expectStatus()
                    .isEqualTo(HttpStatus.INTERNAL_SERVER_ERROR)
                    .bodyText()

            listOf(ChassisTestController.SECRET, "IllegalStateException", "Exception", "at org.", "trace").forEach {
                assertFalse(it in text, "the body leaks '$it': $text")
            }
            get("/api/v1/boom").expectProblem(HttpStatus.INTERNAL_SERVER_ERROR, CommonErrorCodes.INTERNAL_ERROR)
        }

        @Test
        fun `an invalid body renders 400 validation_failed listing each field`() {
            val body =
                client
                    .post()
                    .uri("/api/v1/things")
                    .headers { it.setBearerAuth(token) }
                    .contentType(MediaType.APPLICATION_JSON)
                    .bodyValue("""{"display_name":" ","tags":["a","b","c"]}""")
                    .exchange()
                    .expectProblem(HttpStatus.BAD_REQUEST, CommonErrorCodes.VALIDATION_FAILED)

            assertEquals(
                listOf("#/display_name" to "not_blank", "#/tags" to "size"),
                body.errors.map { it.pointer to it.code }.sortedBy { it.first },
            )
            assertTrue(body.errors.all { it.detail.isNotBlank() })
        }

        @Test
        fun `a query parameter of the wrong type renders 400 validation_failed without naming Java types`() {
            val text =
                get("/api/v1/things?limit=abc")
                    .expectStatus()
                    .isBadRequest
                    .bodyText()
            val body = ProtocolJson.decodeFromString(ProblemBody.serializer(), text)

            assertEquals(CommonErrorCodes.VALIDATION_FAILED, body.code)
            assertEquals(listOf(FieldError("#/limit", "type_mismatch", "has the wrong type")), body.errors)
            listOf("java", "String", "Integer", "int'", "convert", "abc", "Exception").forEach {
                assertFalse(it in text, "the body leaks '$it': $text")
            }
        }

        @Test
        fun `a query parameter that breaks a constraint keeps the constraint's message`() {
            val body = get("/api/v1/things?limit=0").expectProblem(HttpStatus.BAD_REQUEST, CommonErrorCodes.VALIDATION_FAILED)

            assertEquals(listOf(FieldError("#/limit", "min", Page.LIMIT_TOO_SMALL)), body.errors)
        }

        @Test
        fun `a valid body reaches the handler through ProtocolJson`() {
            val text =
                client
                    .post()
                    .uri("/api/v1/things")
                    .headers { it.setBearerAuth(token) }
                    .contentType(MediaType.APPLICATION_JSON)
                    .bodyValue("""{"display_name":"lamp"}""")
                    .exchange()
                    .expectStatus()
                    .isOk
                    .bodyText()

            assertEquals("""{"text":"lamp"}""", text)
        }

        @Test
        fun `a body that is not JSON renders 400 bad_request`() {
            client
                .post()
                .uri("/api/v1/things")
                .headers { it.setBearerAuth(token) }
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{not json")
                .exchange()
                .expectProblem(HttpStatus.BAD_REQUEST, CommonErrorCodes.BAD_REQUEST)
        }

        @Test
        fun `an unknown route renders 404 not_found`() {
            get("/api/v1/nowhere").expectProblem(HttpStatus.NOT_FOUND, CommonErrorCodes.NOT_FOUND)
        }

        @Test
        fun `a method the route does not take renders 405 method_not_allowed with Allow`() {
            client
                .delete()
                .uri("/api/v1/me")
                .headers { it.setBearerAuth(token) }
                .exchange()
                .expectHeader()
                .valueEquals(HttpHeaders.ALLOW, "GET")
                .expectProblem(HttpStatus.METHOD_NOT_ALLOWED, CommonErrorCodes.METHOD_NOT_ALLOWED)
        }

        @Test
        fun `a content type the route does not read renders 415 unsupported_media_type`() {
            client
                .post()
                .uri("/api/v1/things")
                .headers { it.setBearerAuth(token) }
                .contentType(MediaType.TEXT_PLAIN)
                .bodyValue("lamp")
                .exchange()
                .expectProblem(HttpStatus.UNSUPPORTED_MEDIA_TYPE, CommonErrorCodes.UNSUPPORTED_MEDIA_TYPE)
        }

        @Test
        fun `a request without an id gets a new one`() {
            val id =
                get("/api/v1/request-id")
                    .expectStatus()
                    .isOk
                    .returnResult(String::class.java)
                    .responseHeaders
                    .getFirst(REQUEST_ID_HEADER)
                    .orEmpty()

            assertTrue(isSafeRequestId(id), id)
        }

        @Test
        fun `a safe request id is returned and reaches the Reactor context`() {
            val text =
                client
                    .get()
                    .uri("/api/v1/request-id")
                    .headers {
                        it.setBearerAuth(token)
                        it.set(REQUEST_ID_HEADER, "edge-1.a_b")
                    }.exchange()
                    .expectHeader()
                    .valueEquals(REQUEST_ID_HEADER, "edge-1.a_b")
                    .bodyText()

            assertEquals("""{"text":"edge-1.a_b"}""", text)
        }

        @Test
        fun `an unsafe request id is replaced`() {
            client
                .get()
                .uri("/api/v1/request-id")
                .headers {
                    it.setBearerAuth(token)
                    it.set(REQUEST_ID_HEADER, "<script>")
                }.exchange()
                .expectHeader()
                .value(REQUEST_ID_HEADER) { assertTrue(it != "<script>" && isSafeRequestId(it), it) }
        }

        @Test
        fun `a refused request gets a request id too`() {
            client
                .get()
                .uri("/api/v1/me")
                .exchange()
                .expectStatus()
                .isUnauthorized
                .expectHeader()
                .exists(REQUEST_ID_HEADER)
        }

        private fun get(path: String): WebTestClient.ResponseSpec =
            client
                .get()
                .uri(path)
                .headers { it.setBearerAuth(token) }
                .exchange()
    }
