package org.voidchat.common.web

import org.springframework.beans.TypeMismatchException
import org.springframework.http.HttpHeaders
import org.springframework.http.HttpInputMessage
import org.springframework.http.HttpMethod
import org.springframework.http.HttpStatus
import org.springframework.http.converter.HttpMessageNotReadableException
import org.springframework.validation.BeanPropertyBindingResult
import org.springframework.validation.BindException
import org.springframework.web.server.MethodNotAllowedException
import org.springframework.web.server.ResponseStatusException
import org.voidchat.protocol.FieldError
import org.voidchat.protocol.ProblemBody
import org.voidchat.protocol.ProtocolJson
import kotlin.test.Test
import kotlin.test.assertEquals

class ProblemMappingTest {
    @Test
    fun `only a server error the service did not raise itself is unexpected`() {
        val bug = IllegalStateException("a bug")
        val raised = problem(HttpStatus.SERVICE_UNAVAILABLE, "down", "Down.")

        assertEquals(true, isUnexpected(bug, problemOf(bug)))
        assertEquals(false, isUnexpected(raised, raised.problem))
        assertEquals(false, isUnexpected(ResponseStatusException(HttpStatus.NOT_FOUND), problemOfStatus(404)))
    }

    @Test
    fun `the container's error is its exception's problem, else its status's, else a 500`() {
        val raised = problem(HttpStatus.CONFLICT, "taken", "Taken.")

        assertEquals(raised.problem, containerProblem(raised, 500))
        assertEquals(problemOfStatus(400), containerProblem(null, 400))
        assertEquals(problemOfStatus(500), containerProblem(null, null))
    }

    @Test
    fun `a problem keeps its status, code, detail and fields`() {
        val errors = listOf(FieldError("#/name", "too_long", "is too long"))

        assertEquals(
            Problem(422, "name_taken", "The name is taken.", errors),
            problemOf(problem(HttpStatus.UNPROCESSABLE_CONTENT, "name_taken", "The name is taken.", errors)),
        )
    }

    @Test
    fun `validationFailed is a 400 validation_failed problem`() {
        val errors = listOf(FieldError("#/name", "required", "is required"))

        assertEquals(
            Problem(400, CommonErrorCodes.VALIDATION_FAILED, "The request has invalid fields.", errors),
            validationFailed(errors).problem,
        )
    }

    @Test
    fun `framework errors get the code of their status, a fixed detail and their headers`() {
        val notFound = problemOf(ResponseStatusException(HttpStatus.NOT_FOUND, "No static resource com.example.Secret"))
        val notAllowed = problemOf(MethodNotAllowedException(HttpMethod.DELETE, listOf(HttpMethod.GET)))

        assertEquals(Problem(404, CommonErrorCodes.NOT_FOUND, "There is nothing at this address."), notFound)
        assertEquals(405 to CommonErrorCodes.METHOD_NOT_ALLOWED, notAllowed.status to notAllowed.code)
        assertEquals(listOf("GET"), notAllowed.headers["Allow"])
    }

    @Test
    fun `Spring MVC's binding failures are 400 validation_failed with every invalid field`() {
        val errors =
            BeanPropertyBindingResult(Renamed(displayName = " "), "renamed").apply {
                rejectValue("displayName", "NotBlank", "must not be blank")
            }

        val problem = problemOf(BindException(errors))

        assertEquals(400 to CommonErrorCodes.VALIDATION_FAILED, problem.status to problem.code)
        assertEquals(listOf("#/display_name" to "not_blank"), problem.errors.map { it.pointer to it.code })
    }

    @Test
    fun `an unreadable body or a parameter of the wrong type is a 400 bad_request that names no Java type`() {
        val unreadable = HttpMessageNotReadableException("JSON parse error: Cannot construct java.lang.Integer", EMPTY_INPUT)
        val mismatch = TypeMismatchException("seven", Long::class.java)

        assertEquals(
            List(2) { Problem(400, CommonErrorCodes.BAD_REQUEST, "The request cannot be read.") },
            listOf(unreadable, mismatch).map(::problemOf),
        )
    }

    @Test
    fun `server errors from the framework leak nothing`() {
        val problem = problemOf(ResponseStatusException(HttpStatus.BAD_GATEWAY, "upstream 10.0.0.7 refused"))

        assertEquals(Problem(502, CommonErrorCodes.INTERNAL_ERROR, "Something went wrong on our side."), problem)
    }

    @Test
    fun `anything else is a 500 internal_error`() {
        assertEquals(
            Problem(500, CommonErrorCodes.INTERNAL_ERROR, "Something went wrong on our side."),
            problemOf(IllegalStateException("secret")),
        )
    }

    @Test
    fun `status codes map to stable codes`() {
        assertEquals(
            listOf(
                "bad_request",
                "unauthenticated",
                "not_found",
                "unsupported_media_type",
                "client_error",
                "unavailable",
                "internal_error",
            ),
            listOf(400, 401, 404, 415, 418, 503, 504).map(::codeForStatus),
        )
    }

    @Test
    fun `property paths become JSON pointers with JSON names`() {
        assertEquals(
            listOf("#", "#/display_name", "#/address/street_name", "#/tags/0", "#/labels/someKey", "#/a~1b~0c"),
            listOf("", "displayName", "address.streetName", "tags[0]", "labels[someKey]", "a/b~c").map(::jsonPointer),
        )
    }

    @Test
    fun `every chassis code is listed once`() {
        assertEquals(CommonErrorCodes.ALL.distinct(), CommonErrorCodes.ALL)
    }

    @Test
    fun `a problem renders as an RFC 9457 body without empty fields`() {
        val body = Problem(404, "thing_not_found", "There is no thing 7.").toBody(instance = "/api/v1/things/7")

        assertEquals(
            """{"type":"about:blank","title":"Not Found","status":404,"code":"thing_not_found",""" +
                """"detail":"There is no thing 7.","instance":"/api/v1/things/7"}""",
            ProtocolJson.encodeToString(ProblemBody.serializer(), body),
        )
    }

    private data class Renamed(
        val displayName: String,
    )

    private companion object {
        val EMPTY_INPUT: HttpInputMessage =
            object : HttpInputMessage {
                override fun getBody() = ByteArray(0).inputStream()

                override fun getHeaders() = HttpHeaders()
            }
    }
}
