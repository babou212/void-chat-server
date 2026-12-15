package org.voidchat.common.chassis

import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.webtestclient.autoconfigure.AutoConfigureWebTestClient
import org.springframework.http.HttpStatus
import org.springframework.http.MediaType
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.springframework.test.web.reactive.server.WebTestClient
import org.voidchat.common.testing.TestIssuer
import org.voidchat.protocol.ProblemBody
import org.voidchat.protocol.ProtocolJson
import kotlin.test.assertEquals

/**
 * The chassis test service on a real port, trusting [TestIssuer.shared]: the production token configuration. Test
 * classes extend it so they share one Spring context.
 */
@SpringBootTest(classes = [ChassisTestApplication::class], webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@AutoConfigureWebTestClient
abstract class ChassisWebTest {
    companion object {
        @DynamicPropertySource
        @JvmStatic
        fun issuer(registry: DynamicPropertyRegistry) = TestIssuer.shared.register(registry)
    }
}

/** Expects a problem+json response with [status] and [code], and returns its body. */
fun WebTestClient.ResponseSpec.expectProblem(
    status: HttpStatus,
    code: String,
): ProblemBody {
    val text =
        expectStatus()
            .isEqualTo(status)
            .expectHeader()
            .contentType(MediaType.APPLICATION_PROBLEM_JSON)
            .expectBody(String::class.java)
            .returnResult()
            .responseBody
            .orEmpty()
    val body = ProtocolJson.decodeFromString(ProblemBody.serializer(), text)
    assertEquals(code, body.code, text)
    assertEquals(status.value(), body.status, text)
    assertEquals("about:blank", body.type)
    assertEquals(status.reasonPhrase, body.title)
    return body
}

/** The response body as text. */
fun WebTestClient.ResponseSpec.bodyText(): String =
    expectBody(String::class.java)
        .returnResult()
        .responseBody
        .orEmpty()
