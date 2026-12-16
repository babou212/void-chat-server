package org.voidchat.common.testing

import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.jsonObject
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNotEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.voidchat.common.web.CommonErrorCodes
import org.voidchat.common.web.REQUEST_ID_HEADER
import org.voidchat.common.web.isSafeRequestId
import org.voidchat.protocol.ProblemBody
import org.voidchat.protocol.ProtocolJson
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse

/**
 * The REST chassis contract (VOID-008, VOID-103): how every service answers, whichever web stack it runs on. A test
 * class boots a service on a real port and extends this class with the service's address, and the same tests run
 * against it. The service serves the routes of the chassis samples:
 *
 * - `GET /api/v1/me`: the caller's principal (scope `api`), with snake_case names;
 * - `GET /api/v1/elevated`: the same, opened by the service to the scope `elevated` only;
 * - `GET /api/v1/public`: opened by the service to everyone, as a [org.voidchat.common.security.PublicRoutes] bean;
 * - `GET /api/v1/things/{id}`: always 404 [THING_NOT_FOUND], "There is no thing {id}.";
 * - `POST /api/v1/things`: a body `{"display_name": ...}` whose name must not be blank;
 * - `GET /api/v1/boom`: throws an exception whose message is [SECRET].
 *
 * Requests go through the JDK's HttpClient, so neither stack's test client takes part. Tokens come from
 * [TestIssuer.shared], which this class registers as the service's issuer.
 */
abstract class ChassisContract {
    /** Where the service listens, such as `http://localhost:8080`. */
    abstract val baseUrl: String

    private val issuer = TestIssuer.shared

    @Test
    fun `missing token is 401 unauthenticated with WWW-Authenticate Bearer`() {
        val response = send(get(ME))

        assertProblem(response, status = 401, CommonErrorCodes.UNAUTHENTICATED, ME)
        assertEquals("Bearer", response.header(WWW_AUTHENTICATE))
    }

    @Test
    fun `bad token is 401 invalid_token`() {
        val response = send(get(ME, token = issuer.tokenSignedByAnotherKey(userId = 42)))

        assertProblem(response, status = 401, CommonErrorCodes.INVALID_TOKEN, ME)
        assertTrue(
            response.header(WWW_AUTHENTICATE).orEmpty().startsWith("""Bearer error="invalid_token""""),
            response.headers().toString(),
        )
    }

    @Test
    fun `missing scope is 403 insufficient_scope`() {
        val response = send(get(ELEVATED, token = issuer.token(userId = 42)))

        assertProblem(response, status = 403, CommonErrorCodes.INSUFFICIENT_SCOPE, ELEVATED)
        assertTrue(response.header(WWW_AUTHENTICATE).orEmpty().contains("""error="insufficient_scope""""), response.headers().toString())
    }

    @Test
    fun `validation error is 400 validation_failed with a pointer to display_name`() {
        val response = send(post(THINGS, body = """{"display_name":" "}""", token = issuer.token(userId = 42)))

        val body = assertProblem(response, status = 400, CommonErrorCodes.VALIDATION_FAILED, THINGS)
        assertEquals(listOf("#/display_name" to "not_blank"), body.errors.map { it.pointer to it.code })
    }

    @Test
    fun `domain error is 404 thing_not_found`() {
        val response = send(get("$THINGS/7", token = issuer.token(userId = 42)))

        val body = assertProblem(response, status = 404, THING_NOT_FOUND, "$THINGS/7")
        assertEquals("There is no thing 7.", body.detail)
    }

    @Test
    fun `uncaught error is 500 internal_error and the body does not contain the secret`() {
        val response = send(get(BOOM, token = issuer.token(userId = 42)))

        assertProblem(response, status = 500, CommonErrorCodes.INTERNAL_ERROR, BOOM)
        listOf(SECRET, "Exception", "at org.").forEach { assertFalse(it in response.body(), "The body leaks '$it': ${response.body()}") }
    }

    @Test
    fun `an expired token on a public route passes, as if it had none`() {
        val response = send(get(PUBLIC, token = issuer.expiredToken(userId = 42)))

        assertEquals(200, response.statusCode(), response.body())
    }

    @Test
    fun `a bad or malformed token on a public route passes, as if it had none`() {
        listOf(issuer.tokenSignedByAnotherKey(userId = 42), "not-a-token").forEach { token ->
            val response = send(get(PUBLIC, token = token))

            assertEquals(200, response.statusCode(), "${token.take(TOKEN_PREFIX)}…: ${response.body()}")
        }
    }

    @Test
    fun `a safe X-Request-Id is echoed and an unsafe one is replaced`() {
        val echoed = send(get(PUBLIC, requestId = "edge-1.a_b"))
        val replaced = send(get(PUBLIC, requestId = "not safe!"))

        assertEquals(listOf(200, 200), listOf(echoed, replaced).map { it.statusCode() })
        assertEquals("edge-1.a_b", echoed.header(REQUEST_ID_HEADER))
        val newId = replaced.header(REQUEST_ID_HEADER).orEmpty()
        assertNotEquals("not safe!", newId)
        assertTrue(isSafeRequestId(newId), newId)
    }

    @Test
    fun `a valid token reaches the me route and the body is snake_case`() {
        val token = issuer.token(userId = 42, extra = mapOf("login_session" to "session-1", "mfa" to true))

        val response = send(get(ME, token = token))

        assertEquals(200, response.statusCode(), response.body())
        assertTrue(isSafeRequestId(response.header(REQUEST_ID_HEADER).orEmpty()), response.headers().toString())
        val body = Json.parseToJsonElement(response.body()).jsonObject
        assertEquals(JsonPrimitive("42"), body["user_id"], response.body())
        assertEquals(JsonPrimitive("session-1"), body["login_session"], response.body())
        assertEquals(JsonPrimitive(true), body["mfa"], response.body())
        assertNull(body["userId"], response.body())
    }

    private fun get(
        path: String,
        token: String? = null,
        requestId: String? = null,
    ): HttpRequest = request(path, token, requestId).GET().build()

    private fun post(
        path: String,
        body: String,
        token: String,
    ): HttpRequest =
        request(path, token, requestId = null)
            .header(CONTENT_TYPE, "application/json")
            .POST(HttpRequest.BodyPublishers.ofString(body))
            .build()

    private fun request(
        path: String,
        token: String?,
        requestId: String?,
    ): HttpRequest.Builder =
        HttpRequest
            .newBuilder(URI.create(baseUrl + path))
            .apply { token?.let { header(AUTHORIZATION, "Bearer $it") } }
            .apply { requestId?.let { header(REQUEST_ID_HEADER, it) } }

    private fun send(request: HttpRequest): HttpResponse<String> = client.send(request, HttpResponse.BodyHandlers.ofString())

    private fun HttpResponse<*>.header(name: String): String? = headers().firstValue(name).orElse(null)

    /**
     * Expects a problem+json response with [status] and [code] whose instance is [path], carrying a request id, and
     * returns its body.
     */
    private fun assertProblem(
        response: HttpResponse<String>,
        status: Int,
        code: String,
        path: String,
    ): ProblemBody {
        assertEquals(status, response.statusCode(), response.body())
        assertTrue(response.header(CONTENT_TYPE).orEmpty().startsWith(PROBLEM_JSON), response.headers().toString())
        assertTrue(isSafeRequestId(response.header(REQUEST_ID_HEADER).orEmpty()), response.headers().toString())
        val body = ProtocolJson.decodeFromString(ProblemBody.serializer(), response.body())
        assertEquals(code, body.code, response.body())
        assertEquals(status, body.status, response.body())
        assertEquals(path, body.instance, response.body())
        assertEquals("about:blank", body.type, response.body())
        return body
    }

    companion object {
        /** The code of the sample's domain error. */
        const val THING_NOT_FOUND = "thing_not_found"

        /** The message of the sample's uncaught exception, which must never reach the caller. */
        const val SECRET = "the database password is hunter2"

        private const val ME = "/api/v1/me"
        private const val ELEVATED = "/api/v1/elevated"
        private const val PUBLIC = "/api/v1/public"
        private const val THINGS = "/api/v1/things"
        private const val BOOM = "/api/v1/boom"
        private const val AUTHORIZATION = "Authorization"
        private const val CONTENT_TYPE = "Content-Type"
        private const val WWW_AUTHENTICATE = "WWW-Authenticate"
        private const val PROBLEM_JSON = "application/problem+json"
        private const val TOKEN_PREFIX = 12

        private val client: HttpClient = HttpClient.newHttpClient()

        /** The service trusts [TestIssuer.shared], which signs the contract's tokens. */
        @DynamicPropertySource
        @JvmStatic
        fun issuer(registry: DynamicPropertyRegistry) = TestIssuer.shared.register(registry)
    }
}
