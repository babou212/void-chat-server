package org.voidchat.common.web

import kotlinx.serialization.ExperimentalSerializationApi
import kotlinx.serialization.descriptors.PrimitiveKind
import kotlinx.serialization.descriptors.PrimitiveSerialDescriptor
import org.springframework.beans.TypeMismatchException
import org.springframework.context.MessageSourceResolvable
import org.springframework.http.HttpStatus
import org.springframework.http.converter.HttpMessageNotReadableException
import org.springframework.util.ClassUtils
import org.springframework.validation.BindException
import org.springframework.validation.Errors
import org.springframework.validation.ObjectError
import org.springframework.validation.method.ParameterErrors
import org.springframework.web.ErrorResponse
import org.springframework.web.bind.support.WebExchangeBindException
import org.springframework.web.method.annotation.HandlerMethodValidationException
import org.voidchat.protocol.FieldError
import org.voidchat.protocol.ProtocolJson

/**
 * The problem an exception that reached the edge of a request renders as. Pure: the effect of writing it is
 * [ProblemExceptionHandler]'s.
 *
 * - a [ProblemException]: its own status, code, detail and fields;
 * - bean-validation and binding failures (WebFlux's [WebExchangeBindException], Spring MVC's
 *   `MethodArgumentNotValidException`, a [BindException]): 400 `validation_failed`, with every invalid field. A field's
 *   detail is bean validation's message for a constraint, and a fixed text for anything else, such as a value of the
 *   wrong type, whose message names Java types;
 * - what Spring MVC reports outside the [ErrorResponse] family: a body it cannot read
 *   ([HttpMessageNotReadableException]) or a parameter of the wrong type ([TypeMismatchException]), 400 `bad_request`,
 *   as WebFlux reports both;
 * - the rest of Spring's [ErrorResponse] family (`ResponseStatusException` and its subclasses): the status they
 *   carry, the code for it ([codeForStatus]), a fixed detail and their headers (`Allow`, `Accept`);
 * - anything else: 500 `internal_error` with a generic detail. Nothing of the exception reaches the caller.
 */
fun problemOf(error: Throwable): Problem =
    when (error) {
        is ProblemException -> error.problem
        is WebExchangeBindException -> validationProblem(fieldErrorsOf(error.bindingResult))
        is BindException -> validationProblem(fieldErrorsOf(error.bindingResult))
        is HandlerMethodValidationException -> validationProblem(fieldErrorsOf(error))
        is HttpMessageNotReadableException, is TypeMismatchException -> problemOfStatus(HttpStatus.BAD_REQUEST.value())
        is ErrorResponse -> statusProblem(error.statusCode.value(), error.headers.headerSet().associate { it.key to it.value.toList() })
        else -> INTERNAL_ERROR
    }

/**
 * The problem of a framework error known only by its [status], such as one the servlet container reports: the code
 * for the status ([codeForStatus]) and a fixed detail.
 */
fun problemOfStatus(status: Int): Problem = statusProblem(status, emptyMap())

/** Whether [error], rendered as [problem], is a bug to log: a server error the service did not raise itself. Pure. */
fun isUnexpected(
    error: Throwable,
    problem: Problem,
): Boolean = problem.status >= HttpStatus.INTERNAL_SERVER_ERROR.value() && error !is ProblemException

/** The problem of an error the servlet container reports: its exception's when it has one, else its [status]'s, else a 500. Pure. */
fun containerProblem(
    error: Throwable?,
    status: Int?,
): Problem = error?.let(::problemOf) ?: problemOfStatus(status ?: HttpStatus.INTERNAL_SERVER_ERROR.value())

/** The code of a framework error with [status]. */
fun codeForStatus(status: Int): String =
    STATUS_CODES[status] ?: when (status) {
        in 400..499 -> CommonErrorCodes.CLIENT_ERROR
        else -> CommonErrorCodes.INTERNAL_ERROR
    }

/**
 * The JSON Pointer (as a URI fragment, `#/address/street`) to the request-body field at Spring's [propertyPath]
 * (`address.street`, `tags[0]`). Property names are written as [ProtocolJson] names them in JSON (snake_case);
 * indexes and map keys are kept as they are.
 */
fun jsonPointer(propertyPath: String): String =
    PATH_TOKEN.findAll(propertyPath).joinToString(separator = "", prefix = "#") { match ->
        val segment = match.groups[1]?.value ?: jsonName(match.value)
        "/" + segment.replace("~", "~0").replace("/", "~1")
    }

/** [name] as [ProtocolJson] writes a property name: snake_case. */
@OptIn(ExperimentalSerializationApi::class)
fun jsonName(name: String): String = ProtocolJson.configuration.namingStrategy?.serialNameForJson(NAME, 0, name) ?: name

private val STATUS_CODES: Map<Int, String> =
    mapOf(
        HttpStatus.BAD_REQUEST.value() to CommonErrorCodes.BAD_REQUEST,
        HttpStatus.UNAUTHORIZED.value() to CommonErrorCodes.UNAUTHENTICATED,
        HttpStatus.FORBIDDEN.value() to CommonErrorCodes.FORBIDDEN,
        HttpStatus.NOT_FOUND.value() to CommonErrorCodes.NOT_FOUND,
        HttpStatus.METHOD_NOT_ALLOWED.value() to CommonErrorCodes.METHOD_NOT_ALLOWED,
        HttpStatus.NOT_ACCEPTABLE.value() to CommonErrorCodes.NOT_ACCEPTABLE,
        HttpStatus.CONFLICT.value() to CommonErrorCodes.CONFLICT,
        HttpStatus.CONTENT_TOO_LARGE.value() to CommonErrorCodes.CONTENT_TOO_LARGE,
        HttpStatus.UNSUPPORTED_MEDIA_TYPE.value() to CommonErrorCodes.UNSUPPORTED_MEDIA_TYPE,
        HttpStatus.SERVICE_UNAVAILABLE.value() to CommonErrorCodes.UNAVAILABLE,
    )

private val DETAILS: Map<String, String> =
    mapOf(
        CommonErrorCodes.BAD_REQUEST to "The request cannot be read.",
        CommonErrorCodes.UNAUTHENTICATED to "This request needs a bearer token.",
        CommonErrorCodes.FORBIDDEN to "This request is not allowed.",
        CommonErrorCodes.NOT_FOUND to "There is nothing at this address.",
        CommonErrorCodes.METHOD_NOT_ALLOWED to "This address does not take this method.",
        CommonErrorCodes.NOT_ACCEPTABLE to "This address cannot answer in an accepted media type.",
        CommonErrorCodes.CONFLICT to "The request conflicts with the current state.",
        CommonErrorCodes.CONTENT_TOO_LARGE to "The request body is too large.",
        CommonErrorCodes.UNSUPPORTED_MEDIA_TYPE to "This address does not read this content type.",
        CommonErrorCodes.CLIENT_ERROR to "The request was refused.",
        CommonErrorCodes.UNAVAILABLE to "The service is unavailable. Try again later.",
    )

private const val INTERNAL_DETAIL = "Something went wrong on our side."

private val INTERNAL_ERROR = Problem(HttpStatus.INTERNAL_SERVER_ERROR.value(), CommonErrorCodes.INTERNAL_ERROR, INTERNAL_DETAIL)

private const val INVALID_FIELD = "is invalid"

/** The detail of a field error that is not a constraint violation, by its code: its own message may name Java types. */
private val BINDING_DETAILS: Map<String, String> =
    mapOf(
        "type_mismatch" to "has the wrong type",
        "required" to "is required",
    )

/**
 * Bean validation's `ConstraintViolation`, when it is on the classpath. Common does not bring bean validation, so it
 * is looked up by name, as Spring looks up optional classes; without it, no error can wrap a violation.
 */
private val CONSTRAINT_VIOLATION: Class<*>? =
    "jakarta.validation.ConstraintViolation"
        .takeIf { ClassUtils.isPresent(it, Problem::class.java.classLoader) }
        ?.let { ClassUtils.forName(it, Problem::class.java.classLoader) }

private val PATH_TOKEN = Regex("""\[([^\]]*)]|[^.\[\]]+""")

private val NAME = PrimitiveSerialDescriptor("org.voidchat.common.web.PropertyName", PrimitiveKind.STRING)

private fun statusProblem(
    status: Int,
    headers: Map<String, List<String>>,
): Problem {
    val code = codeForStatus(status)
    return Problem(status, code, DETAILS[code] ?: INTERNAL_DETAIL, headers = headers)
}

private fun validationProblem(errors: List<FieldError>): Problem =
    Problem(HttpStatus.BAD_REQUEST.value(), CommonErrorCodes.VALIDATION_FAILED, VALIDATION_DETAIL, errors)

private fun fieldErrorsOf(errors: Errors): List<FieldError> =
    errors.fieldErrors.map { FieldError(jsonPointer(it.field), constraintCode(it), detailOf(it)) } +
        errors.globalErrors.map { FieldError(jsonPointer(""), constraintCode(it), detailOf(it)) }

/**
 * Bean validation's message when [error] wraps a constraint violation; otherwise a fixed text for its code. A binding
 * failure's message is Spring's, such as "Failed to convert value of type 'java.lang.String' to required type 'int'".
 */
private fun detailOf(error: ObjectError): String =
    if (CONSTRAINT_VIOLATION?.let(error::contains) == true) {
        error.defaultMessage ?: INVALID_FIELD
    } else {
        BINDING_DETAILS[constraintCode(error)] ?: INVALID_FIELD
    }

/** Method validation is bean validation: Spring makes these errors from constraint violations only, so their messages stay. */
private fun fieldErrorsOf(error: HandlerMethodValidationException): List<FieldError> =
    error.parameterValidationResults.flatMap { result ->
        when (result) {
            is ParameterErrors -> fieldErrorsOf(result)
            else -> {
                val pointer = jsonPointer(result.methodParameter.parameterName.orEmpty())
                result.resolvableErrors.map { FieldError(pointer, constraintCode(it), it.defaultMessage ?: INVALID_FIELD) }
            }
        }
    } + error.crossParameterValidationResults.map { FieldError(jsonPointer(""), constraintCode(it), it.defaultMessage ?: INVALID_FIELD) }

/** The constraint's name in snake_case: Spring lists the codes of an error from the most specific to the plain name. */
private fun constraintCode(error: MessageSourceResolvable): String = jsonName(error.codes?.lastOrNull() ?: "invalid")
