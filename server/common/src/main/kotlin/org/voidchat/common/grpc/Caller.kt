package org.voidchat.common.grpc

import arrow.core.Either
import arrow.core.raise.either
import io.grpc.Metadata
import io.grpc.ServerCall
import io.grpc.Status
import io.grpc.kotlin.CoroutineContextServerInterceptor
import io.grpc.stub.AbstractStub
import io.grpc.stub.MetadataUtils
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.reactor.awaitSingleOrNull
import org.springframework.security.core.context.ReactiveSecurityContextHolder
import org.springframework.security.oauth2.jwt.Jwt
import org.voidchat.common.security.parseUserId
import org.voidchat.common.web.REQUEST_ID_KEY
import org.voidchat.common.web.isSafeRequestId
import org.voidchat.protocol.Snowflake
import reactor.core.publisher.Mono
import kotlin.coroutines.AbstractCoroutineContextElement
import kotlin.coroutines.CoroutineContext

/**
 * Who a gRPC call is made for, as the calling service says: the user whose request it serves, if any, and the id of
 * the request it is part of. Information from a trusted caller, not proof: the caller is a service, and a method that
 * must not trust its caller says so in its own rules.
 */
data class Caller(
    val actingUserId: Snowflake?,
    val requestId: String?,
)

/** Why a call's metadata does not make a [Caller]. */
sealed interface CallerError {
    /** `x-acting-user-id` is not a user id: a positive decimal number, written without sign or leading zeros. */
    data class InvalidActingUser(
        val value: String,
    ) : CallerError
}

/** The metadata key of [Caller.actingUserId]. */
val ACTING_USER_ID_KEY: Metadata.Key<String> = Metadata.Key.of("x-acting-user-id", Metadata.ASCII_STRING_MARSHALLER)

/** The metadata key of [Caller.requestId]. */
val REQUEST_ID_METADATA_KEY: Metadata.Key<String> = Metadata.Key.of("x-request-id", Metadata.ASCII_STRING_MARSHALLER)

/** This caller as call metadata, with only the keys it has values for. */
fun Caller.toMetadata(): Metadata =
    Metadata().apply {
        actingUserId?.let { put(ACTING_USER_ID_KEY, it.value.toString()) }
        requestId?.let { put(REQUEST_ID_METADATA_KEY, it) }
    }

/**
 * The [Caller] in a call's [headers]. Pure. An acting user id that is not a user id is an error; a request id that is
 * not safe to log ([isSafeRequestId]) is dropped, as the REST chassis replaces one.
 */
fun callerOf(headers: Metadata): Either<CallerError, Caller> =
    either {
        Caller(
            actingUserId =
                headers.get(ACTING_USER_ID_KEY)?.let { value ->
                    parseUserId(value).mapLeft { CallerError.InvalidActingUser(value) }.bind()
                },
            requestId = headers.get(REQUEST_ID_METADATA_KEY)?.takeIf(::isSafeRequestId),
        )
    }

/** This stub, sending [caller] with every call. */
fun <S : AbstractStub<S>> S.withCaller(caller: Caller): S = withInterceptors(MetadataUtils.newAttachHeadersInterceptor(caller.toMetadata()))

/** Holds the [Caller] of the gRPC call a coroutine handles. */
class CallerElement(
    val caller: Caller,
) : AbstractCoroutineContextElement(Key) {
    companion object Key : CoroutineContext.Key<CallerElement>
}

/**
 * The [Caller] of the gRPC call being handled. Calling it outside a gRPC handler is a bug and throws
 * [IllegalStateException].
 */
suspend fun currentCaller(): Caller =
    checkNotNull(currentCoroutineContext()[CallerElement]?.caller) { "currentCaller() needs a coroutine handling a gRPC call" }

/**
 * The [Caller] a REST handler passes on when it calls another service: the user of its bearer token, if the token's
 * subject is a user id, and the request id the REST chassis gave the request (Reactor context [REQUEST_ID_KEY]).
 *
 * Reactive services only: it reads the Reactor context, which a servlet request does not have, so there it would
 * return an empty caller. A servlet service (identity) builds its [Caller] from `servletPrincipal()` and the request's
 * id itself.
 */
suspend fun callerOfRequest(): Caller {
    val authentication = ReactiveSecurityContextHolder.getContext().awaitSingleOrNull()?.authentication
    val requestId = Mono.deferContextual { Mono.justOrEmpty(it.getOrEmpty<String>(REQUEST_ID_KEY)) }.awaitSingleOrNull()
    return Caller(
        actingUserId = (authentication?.principal as? Jwt)?.subject?.let { parseUserId(it).getOrNull() },
        requestId = requestId,
    )
}

/**
 * Reads the [Caller] of every gRPC call into the coroutine context of its handler, for [currentCaller]. A call whose
 * metadata does not make a caller is refused with INVALID_ARGUMENT before it reaches the handler.
 *
 * It throws a `StatusRuntimeException` rather than the `StatusException` its base class handles: the base class
 * closes the call itself and rethrows, and Spring gRPC's exception interceptor, which sits outside, would close it a
 * second time. Thrown this way, the exception interceptor closes it once with its status.
 */
class CallerServerInterceptor : CoroutineContextServerInterceptor() {
    override fun coroutineContext(
        call: ServerCall<*, *>,
        headers: Metadata,
    ): CoroutineContext =
        callerOf(headers).fold(
            ifLeft = { error -> throw Status.INVALID_ARGUMENT.withDescription(describe(error)).asRuntimeException() },
            ifRight = ::CallerElement,
        )

    private fun describe(error: CallerError): String =
        when (error) {
            is CallerError.InvalidActingUser -> "${ACTING_USER_ID_KEY.name()} is not a user id"
        }
}
