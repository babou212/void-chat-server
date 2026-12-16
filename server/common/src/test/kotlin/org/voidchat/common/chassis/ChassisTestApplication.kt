package org.voidchat.common.chassis

import jakarta.validation.Valid
import jakarta.validation.constraints.Min
import jakarta.validation.constraints.NotBlank
import jakarta.validation.constraints.Size
import kotlinx.coroutines.delay
import kotlinx.coroutines.reactor.awaitSingle
import kotlinx.serialization.Serializable
import org.slf4j.LoggerFactory
import org.springframework.boot.SpringBootConfiguration
import org.springframework.boot.autoconfigure.EnableAutoConfiguration
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Import
import org.springframework.http.HttpMethod
import org.springframework.http.HttpStatus
import org.springframework.security.config.Customizer
import org.springframework.security.config.web.server.ServerHttpSecurity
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
import org.voidchat.common.security.PublicRoute
import org.voidchat.common.security.PublicRoutes
import org.voidchat.common.security.currentPrincipal
import org.voidchat.common.web.REQUEST_ID_KEY
import org.voidchat.common.web.problem
import org.voidchat.protocol.Snowflake
import reactor.core.publisher.Mono

/**
 * A minimal reactive service on the REST chassis, with nothing but its auto-configuration. The data stores on the
 * test classpath are left out: this service has none.
 */
@SpringBootConfiguration
@EnableAutoConfiguration(
    excludeName = [
        "org.springframework.boot.r2dbc.autoconfigure.R2dbcAutoConfiguration",
        "org.springframework.boot.jdbc.autoconfigure.DataSourceAutoConfiguration",
    ],
)
@Import(ChassisTestController::class)
class ChassisTestApplication {
    /** The service's own rule, next to its routes: one route for another scope. */
    @Bean
    fun serviceRoutes(): Customizer<ServerHttpSecurity> =
        Customizer { http ->
            http.authorizeExchange { exchanges -> exchanges.pathMatchers("/api/v1/elevated").hasAuthority("SCOPE_elevated") }
        }

    /** The route the service opens to everyone. */
    @Bean
    fun publicRoutes(): PublicRoutes = PublicRoutes(PublicRoute(HttpMethod.GET, "/api/v1/public"))
}

@RestController
@RequestMapping("/api/v1")
class ChassisTestController {
    /** Needs only the default rule, the scope `api`. */
    @GetMapping("/me")
    suspend fun me(): PrincipalView = currentPrincipal().toView()

    /** Added without a rule of its own. */
    @GetMapping("/plain")
    fun plain(): Note = Note("plain")

    /** Opened by the service to the scope `elevated`. */
    @GetMapping("/elevated")
    suspend fun elevated(): PrincipalView = currentPrincipal().toView()

    /** Opened by the service to everyone. */
    @GetMapping("/public")
    fun open(): Note = Note("public")

    /** A domain error, mapped through problem(). */
    @GetMapping("/things/{id}")
    fun thing(
        @PathVariable id: Long,
    ): Note = throw problem(HttpStatus.NOT_FOUND, THING_NOT_FOUND, "There is no thing $id.")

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

    /** The request id, as the Reactor context holds it. */
    @GetMapping("/request-id")
    suspend fun requestId(): Note = Note(Mono.deferContextual { Mono.just(it.get<String>(REQUEST_ID_KEY)) }.awaitSingle())

    /**
     * Logs [line] after a suspension, which resumes on another thread, and answers with the traceparent of the span
     * it ran in.
     */
    @GetMapping("/log")
    suspend fun log(
        @RequestParam line: String,
    ): Note {
        delay(1)
        log.info(line)
        return Note(currentTraceParent().orEmpty())
    }

    companion object {
        private val log = LoggerFactory.getLogger(ChassisTestController::class.java)

        const val THING_NOT_FOUND = "thing_not_found"
        const val SECRET = "the database password is hunter2"
    }
}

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

@Serializable
data class CreateThing(
    @field:NotBlank val displayName: String,
    @field:Size(max = 2) val tags: List<String> = emptyList(),
)
