package org.voidchat.mvcsample

import jakarta.servlet.http.HttpServletRequest
import jakarta.validation.Valid
import jakarta.validation.constraints.Min
import jakarta.validation.constraints.NotBlank
import jakarta.validation.constraints.Size
import kotlinx.serialization.Serializable
import org.slf4j.LoggerFactory
import org.springframework.http.HttpStatus
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.ModelAttribute
import org.springframework.web.bind.annotation.PathVariable
import org.springframework.web.bind.annotation.PostMapping
import org.springframework.web.bind.annotation.RequestBody
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.RequestParam
import org.springframework.web.bind.annotation.RestController
import org.voidchat.common.observability.currentTraceParent
import org.voidchat.common.security.Principal
import org.voidchat.common.security.servletPrincipal
import org.voidchat.common.web.problem
import org.voidchat.common.web.requestId
import org.voidchat.protocol.Snowflake

/**
 * The routes of the REST chassis contract, as the reactive chassis test service serves them, `/slow`, which holds
 * a database connection for the virtual-thread load test, and `/log`, which writes a log line in a request.
 */
@RestController
@RequestMapping("/api/v1")
class SampleRoutes(
    private val jdbc: JdbcClient,
) {
    /** Needs only the default rule, the scope `api`. */
    @GetMapping("/me")
    fun me(): PrincipalView = servletPrincipal().toView()

    /** Added without a rule of its own. */
    @GetMapping("/plain")
    fun plain(): Note = Note("plain")

    /** Opened by the service to the scope `elevated`. */
    @GetMapping("/elevated")
    fun elevated(): PrincipalView = servletPrincipal().toView()

    /** Opened by the service to everyone. */
    @GetMapping("/public")
    fun open(): Note = Note("public")

    /** A domain error, mapped through problem(). */
    @GetMapping("/things/{id}")
    fun thing(
        @PathVariable id: Long,
    ): Note = throw problem(HttpStatus.NOT_FOUND, MvcSampleErrorCodes.THING_NOT_FOUND, "There is no thing $id.")

    /** A bug. */
    @GetMapping("/boom")
    fun boom(): Note = throw IllegalStateException(SECRET)

    /** Validated query parameters, bound to an object. */
    @GetMapping("/things")
    fun things(
        @Valid @ModelAttribute page: Page,
    ): Note = Note("limit ${page.limit}")

    /** A validated body. */
    @PostMapping("/things")
    fun create(
        @Valid @RequestBody thing: CreateThing,
    ): Note = Note(thing.displayName)

    /** Holds a database connection for 3 s, on the request's thread: open to everyone, for the load test. */
    @GetMapping("/slow")
    fun slow(): Slept {
        jdbc.sql("SELECT 1 FROM pg_sleep(3)").query(Int::class.java).single()
        return Slept(virtualThread = Thread.currentThread().isVirtual)
    }

    /** The request id, as the request's attributes hold it. */
    @GetMapping("/request-id")
    fun requestId(request: HttpServletRequest): Note = Note(request.requestId().orEmpty())

    /** Logs [line], and answers the traceparent of the span it was logged in. */
    @GetMapping("/log")
    fun log(
        @RequestParam line: String,
    ): Note {
        log.info(line)
        return Note(currentTraceParent().orEmpty())
    }

    companion object {
        /** The message of the sample's bug, which must never reach the caller. */
        const val SECRET = "the database password is hunter2"

        private val log = LoggerFactory.getLogger(SampleRoutes::class.java)
    }
}

/** A principal as the sample renders it. */
@Serializable
data class PrincipalView(
    val userId: Snowflake,
    val loginSession: String?,
    val scopes: List<String>,
    val verified: Boolean,
    val mfa: Boolean,
    val bot: Boolean,
)

fun Principal.toView(): PrincipalView = PrincipalView(userId, loginSession, scopes.sorted(), verified, mfa, bot)

/** What `/slow` answers: whether it ran on a virtual thread. */
@Serializable
data class Slept(
    val virtualThread: Boolean,
)

/** A line of text. */
@Serializable
data class Note(
    val text: String,
)

/** Query parameters: `?limit=`. */
data class Page(
    @field:Min(1, message = LIMIT_TOO_SMALL) val limit: Int = 20,
) {
    companion object {
        const val LIMIT_TOO_SMALL = "must be at least 1"
    }
}

/** A thing to create. */
@Serializable
data class CreateThing(
    @field:NotBlank val displayName: String,
    @field:Size(max = 2) val tags: List<String> = emptyList(),
)
