package org.voidchat.common.web

import org.springframework.http.HttpStatus
import org.springframework.http.HttpStatusCode
import org.springframework.http.ProblemDetail
import org.springframework.web.ErrorResponseException
import org.voidchat.protocol.FieldError
import org.voidchat.protocol.ProblemBody

/**
 * What an error becomes on the wire, before it is written: the status, the stable [code], a [detail] fit for the
 * caller, the invalid fields of a validation error, and any headers the error asks for (such as `Allow`). Plain
 * data, so the mapping from exceptions to problems stays a pure function. A rate-limit refusal also carries
 * [retryAfter] (seconds) and [global] (see [ProblemBody]).
 */
data class Problem(
    val status: Int,
    val code: String,
    val detail: String,
    val errors: List<FieldError> = emptyList(),
    val headers: Map<String, List<String>> = emptyMap(),
    val retryAfter: Double? = null,
    val global: Boolean? = null,
)

/**
 * A REST error with a stable [code], which a handler throws (or returns as an error signal) and the chassis renders
 * as `application/problem+json`. Build one with [problem]. It is Spring's [ErrorResponseException], so Spring
 * treats it as a known error response too.
 *
 * A problem is an expected outcome, not a bug, so it carries no stack trace.
 */
class ProblemException(
    status: HttpStatusCode,
    val code: String,
    detail: String,
    val errors: List<FieldError> = emptyList(),
) : ErrorResponseException(status, problemDetail(status, code, detail), null) {
    /** The problem this exception renders as. */
    val problem: Problem = Problem(status.value(), code, detail, errors)

    override fun fillInStackTrace(): Throwable = this
}

/**
 * The exception that renders as a problem with [status], [code] and [detail], for example
 * `throw problem(HttpStatus.NOT_FOUND, GuildErrorCodes.UNKNOWN_GUILD, "There is no guild 42.")`. A domain error in
 * an `Either` is mapped to one at the handler, the edge of the service.
 */
fun problem(
    status: HttpStatusCode,
    code: String,
    detail: String,
    errors: List<FieldError> = emptyList(),
): ProblemException = ProblemException(status, code, detail, errors)

/** The 400 `validation_failed` problem for [errors] a service found while checking a request itself. */
fun validationFailed(errors: List<FieldError>): ProblemException =
    problem(HttpStatus.BAD_REQUEST, CommonErrorCodes.VALIDATION_FAILED, VALIDATION_DETAIL, errors)

internal const val VALIDATION_DETAIL = "The request has invalid fields."

/** The RFC 9457 body of [this] problem: no problem types of our own, so the type is `about:blank` and the title the status's. */
fun Problem.toBody(instance: String?): ProblemBody =
    ProblemBody(
        type = ABOUT_BLANK,
        title = titleOf(status),
        status = status,
        code = code,
        detail = detail,
        instance = instance,
        errors = errors,
        retryAfter = retryAfter,
        global = global,
    )

/** The reason phrase of [status], as RFC 9457 asks of the title when the type is `about:blank`. */
fun titleOf(status: Int): String = HttpStatus.resolve(status)?.reasonPhrase ?: "Error"

private const val ABOUT_BLANK = "about:blank"

private fun problemDetail(
    status: HttpStatusCode,
    code: String,
    detail: String,
): ProblemDetail =
    ProblemDetail.forStatusAndDetail(status, detail).apply {
        setProperty("code", code)
    }
