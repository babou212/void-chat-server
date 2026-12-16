package org.voidchat.common.web

import jakarta.servlet.RequestDispatcher
import jakarta.servlet.http.HttpServletRequest
import jakarta.servlet.http.HttpServletResponse
import org.slf4j.LoggerFactory
import org.springframework.boot.webmvc.error.ErrorController
import org.springframework.http.MediaType
import org.springframework.security.access.AccessDeniedException
import org.springframework.security.core.AuthenticationException
import org.springframework.stereotype.Controller
import org.springframework.web.bind.annotation.ExceptionHandler
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.RestControllerAdvice
import org.voidchat.protocol.ProblemBody
import org.voidchat.protocol.ProtocolJson

/**
 * Writes [problem] as the response, with [ProtocolJson], keeping the headers already set (such as `WWW-Authenticate`
 * and `X-Request-Id`) and dropping anything already written to the body. [instance] is the path of the request the
 * problem answers. The servlet twin of the reactive `ServerWebExchange.writeProblem`; the response must not be
 * committed yet.
 */
fun HttpServletResponse.writeProblem(
    problem: Problem,
    instance: String,
) {
    val bytes = ProtocolJson.encodeToString(ProblemBody.serializer(), problem.toBody(instance)).encodeToByteArray()
    resetBuffer()
    status = problem.status
    problem.headers.forEach { (name, values) ->
        values.firstOrNull()?.let { setHeader(name, it) }
        values.drop(1).forEach { addHeader(name, it) }
    }
    contentType = MediaType.APPLICATION_PROBLEM_JSON_VALUE
    setContentLength(bytes.size)
    outputStream.write(bytes)
}

/**
 * Renders every exception a servlet handler throws as `application/problem+json`, as [problemOf] maps it: the servlet
 * twin of the reactive [ProblemExceptionHandler]. An unexpected error is logged with its stack trace and the request
 * id; the caller only sees `internal_error`.
 *
 * Spring Security's own exceptions (from method security, for instance) are left to its filters, which answer them
 * with the 401 and 403 problems, as on the reactive stack. It has the lowest precedence and is registered after the
 * service's own beans, so a service's own `@RestControllerAdvice` is consulted first.
 */
@RestControllerAdvice
class ProblemControllerAdvice {
    private val log = LoggerFactory.getLogger(ProblemControllerAdvice::class.java)

    /** Hands the exception back, so the security filters handle it. */
    @ExceptionHandler(AccessDeniedException::class, AuthenticationException::class)
    fun rethrow(error: Exception): Nothing = throw error

    /** Writes the problem of [error]. */
    @ExceptionHandler(Exception::class)
    fun render(
        error: Exception,
        request: HttpServletRequest,
        response: HttpServletResponse,
    ) {
        if (response.isCommitted) throw error
        val problem = problemOf(error)
        if (isUnexpected(error, problem)) {
            log.error("Request {} {} {} failed with {}", request.requestId(), request.method, request.requestURI, problem.status, error)
        }
        response.writeProblem(problem, request.requestURI)
    }
}

/**
 * Renders what the servlet container reports as an error as a problem too: an exception that escaped the filters, a
 * request it refused, a `sendError`. The container forwards those to the error path (`server.error.path`, by default
 * `/error`); Boot's own error controller backs off when this one exists. The instance is the path of the request
 * that failed, and the request id is kept.
 */
@Controller
@RequestMapping("\${server.error.path:\${error.path:/error}}")
class ProblemErrorController : ErrorController {
    private val log = LoggerFactory.getLogger(ProblemErrorController::class.java)

    /** Writes the problem of the error the container reports, for every method. */
    @RequestMapping
    fun render(
        request: HttpServletRequest,
        response: HttpServletResponse,
    ) {
        val error = request.getAttribute(RequestDispatcher.ERROR_EXCEPTION) as? Throwable
        val status = request.getAttribute(RequestDispatcher.ERROR_STATUS_CODE) as? Int
        val path = request.getAttribute(RequestDispatcher.ERROR_REQUEST_URI) as? String ?: request.requestURI
        val problem = containerProblem(error, status)
        if (error != null && isUnexpected(error, problem)) {
            log.error("Request {} {} {} failed with {}", request.requestId(), request.method, path, problem.status, error)
        }
        request.requestId()?.let { response.setHeader(REQUEST_ID_HEADER, it) }
        response.writeProblem(problem, path)
    }
}
