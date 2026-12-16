package org.voidchat.canary

import arrow.core.getOrElse
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.core.PropagationContextElement
import org.springframework.http.HttpStatus
import org.springframework.http.MediaType
import org.springframework.r2dbc.core.DatabaseClient
import org.springframework.transaction.reactive.TransactionalOperator
import org.springframework.transaction.reactive.executeAndAwait
import org.springframework.web.reactive.function.server.RouterFunction
import org.springframework.web.reactive.function.server.ServerRequest
import org.springframework.web.reactive.function.server.ServerResponse
import org.springframework.web.reactive.function.server.awaitBody
import org.springframework.web.reactive.function.server.bodyValueAndAwait
import org.springframework.web.reactive.function.server.coRouter
import org.voidchat.common.ids.SnowflakeGenerator
import org.voidchat.common.security.currentPrincipal
import org.voidchat.common.web.ProblemException
import org.voidchat.common.web.problem
import org.voidchat.protocol.canary.CreateCanaryPingRequest
import org.voidchat.protocol.mappers.toDto

/** Where pings are posted. */
const val PINGS_PATH = "/api/v1/canary/pings"

/** The ping API's routes. They need the scope `api`, the chassis's default rule. */
@Configuration(proxyBeanMethods = false)
class PingRoutes {
    @Bean
    fun pingHandler(
        ids: SnowflakeGenerator,
        db: DatabaseClient,
        transactions: TransactionalOperator,
    ): PingHandler = PingHandler(ids, db, transactions)

    /**
     * The handlers' coroutines carry the request's thread-local context (Spring's [PropagationContextElement]), as
     * annotated suspend handlers do on their own: the request's observation stays current, so the ping's event is
     * appended in the request's trace.
     */
    @Bean
    fun pingRouter(handler: PingHandler): RouterFunction<ServerResponse> =
        coRouter {
            context { PropagationContextElement() }
            POST(PINGS_PATH, handler::create)
        }
}

/** The effectful shell around [validatePingText] and [Ping.toEvent]: the caller, an id, and one transaction. */
class PingHandler(
    private val ids: SnowflakeGenerator,
    private val db: DatabaseClient,
    private val transactions: TransactionalOperator,
) {
    /**
     * `POST /api/v1/canary/pings` with a [CreateCanaryPingRequest]: stores the ping and appends its event in one
     * transaction, and answers 201 with the ping as clients see it. Invalid text is 400 `invalid_text`.
     */
    suspend fun create(request: ServerRequest): ServerResponse {
        val userId = currentPrincipal().userId
        val text = validatePingText(request.awaitBody<CreateCanaryPingRequest>().text).getOrElse { throw it.toProblem() }
        val ping = Ping(id = ids.next(), userId = userId, text = text)
        transactions.executeAndAwait { db.recordPing(ping) }
        return ServerResponse
            .status(HttpStatus.CREATED)
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValueAndAwait(ping.toPinged().toDto())
    }
}

/** The 400 `invalid_text` problem for [this] error, with a detail that says what is wrong. Pure. */
fun InvalidPingText.toProblem(): ProblemException = problem(HttpStatus.BAD_REQUEST, CanaryErrorCodes.INVALID_TEXT, detail())

private fun InvalidPingText.detail(): String =
    when (this) {
        InvalidPingText.Empty -> "The text is empty or only whitespace."
        is InvalidPingText.TooLong -> "The text has $length characters; at most $MAX_PING_TEXT_LENGTH are allowed."
        is InvalidPingText.ControlCharacter -> {
            "The text contains the control character ${unicodeNotation(codePoint)}; only newlines are allowed."
        }
    }

/** [codePoint] as U+ and at least four hex digits, such as U+0009. */
private fun unicodeNotation(codePoint: Int): String = "U+%04X".format(codePoint)
