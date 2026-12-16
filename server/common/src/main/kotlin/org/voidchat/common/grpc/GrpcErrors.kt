package org.voidchat.common.grpc

import arrow.core.Either
import arrow.core.getOrElse
import arrow.core.left
import arrow.core.raise.Raise
import arrow.core.raise.either
import arrow.core.right
import com.google.rpc.ErrorInfo
import io.grpc.Status
import io.grpc.StatusException
import io.grpc.protobuf.StatusProto
import com.google.protobuf.Any as ProtoAny
import com.google.rpc.Status as RpcStatus

/** The `ErrorInfo` domain of this server's domain errors; a status without it is not one. */
const val ERROR_DOMAIN = "voidchat"

/**
 * A domain error as it crosses a gRPC call: the [status] code, the error [code] the client tells errors apart by (the
 * owning module's error code), a [detail] for people, and [fields] that carry the error's data.
 */
data class GrpcError(
    val status: Status.Code,
    val code: String,
    val detail: String,
    val fields: Map<String, String> = emptyMap(),
)

/** Why a [GrpcError] is not one of a codec's errors. */
sealed interface GrpcDecodeError {
    /** The codec has no error with this [code]: the server is newer than the client, or the error is someone else's. */
    data class UnknownCode(
        val code: String,
    ) : GrpcDecodeError

    /** The error with this [code] should carry [field], and it is missing or malformed. */
    data class MalformedField(
        val code: String,
        val field: String,
    ) : GrpcDecodeError
}

/**
 * How a service's sealed errors cross gRPC: [encode] on the server, [decode] on the client, which parses the error
 * back or says why it cannot ([GrpcDecodeError]). The client and the server share it.
 */
interface GrpcErrorCodec<E> {
    fun encode(error: E): GrpcError

    fun decode(error: GrpcError): Either<GrpcDecodeError, E>
}

/** The status a server ends a call with for this error: a `google.rpc.Status` with one `ErrorInfo` in its details. */
fun GrpcError.toStatusException(): StatusException =
    StatusProto.toStatusException(
        RpcStatus
            .newBuilder()
            .setCode(status.value())
            .setMessage(detail)
            .addDetails(
                ProtoAny.pack(
                    ErrorInfo
                        .newBuilder()
                        .setDomain(ERROR_DOMAIN)
                        .setReason(code)
                        .putAllMetadata(fields)
                        .build(),
                ),
            ).build(),
    )

/** The domain error [error] carries, or null when it is not one of ours: an outage, a bug, a plain status. */
fun grpcErrorOf(error: Throwable): GrpcError? {
    val status = StatusProto.fromThrowable(error) ?: return null
    return status.detailsList
        .asSequence()
        .filter { it.`is`(ErrorInfo::class.java) }
        .mapNotNull { detail -> Either.catch { detail.unpack(ErrorInfo::class.java) }.getOrNull() }
        .firstOrNull { it.domain == ERROR_DOMAIN }
        ?.let { info -> GrpcError(Status.fromCodeValue(status.code).code, info.reason, status.message, info.metadataMap.toMap()) }
}

/**
 * Runs a handler's [block], which may raise one of the service's errors; a raised error ends the call with the status
 * [codec] encodes it as.
 *
 * ```
 * override suspend fun getChannel(request: GetChannelRequest): Channel =
 *     respond(ChannelErrors) { channels.find(request.id) ?: raise(ChannelError.NotFound(request.id)) }
 * ```
 */
suspend fun <E, T> respond(
    codec: GrpcErrorCodec<E>,
    block: suspend Raise<E>.() -> T,
): T = either { block() }.getOrElse { error -> throw codec.encode(error).toStatusException() }

/**
 * Makes a call with [block] and returns the domain error it failed with, as [codec] decodes it, on the left. A failure
 * that is no domain error of ours, or one [codec] cannot decode, is thrown as the outage or bug it is.
 */
suspend fun <E, T> call(
    codec: GrpcErrorCodec<E>,
    block: suspend () -> T,
): Either<E, T> =
    Either.catch { block() }.fold(
        ifLeft = { failure -> grpcErrorOf(failure)?.let { codec.decode(it).getOrNull() }?.left() ?: throw failure },
        ifRight = { it.right() },
    )
