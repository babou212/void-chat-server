package org.voidchat.common.grpc

import arrow.core.Either
import arrow.core.left
import arrow.core.raise.either
import arrow.core.raise.ensureNotNull
import arrow.core.right
import io.grpc.Status
import io.grpc.StatusException
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.voidchat.common.grpc.ProbeService.Companion.BUG
import org.voidchat.common.grpc.ProbeService.Companion.UNKNOWN_CODE
import org.voidchat.proto.testing.v1.FailResponse
import org.voidchat.proto.testing.v1.failRequest
import org.voidchat.proto.testing.v1.failResponse
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

/** The probe service's domain errors. */
sealed interface ProbeError {
    data class NotFound(
        val id: Long,
    ) : ProbeError

    data class Conflict(
        val reason: String,
    ) : ProbeError
}

/** How [ProbeError]s travel: each as its own code, with its data in the fields. */
object ProbeErrors : GrpcErrorCodec<ProbeError> {
    const val NOT_FOUND = "probe_not_found"
    const val CONFLICT = "probe_conflict"

    override fun encode(error: ProbeError): GrpcError =
        when (error) {
            is ProbeError.NotFound ->
                GrpcError(
                    Status.Code.NOT_FOUND,
                    NOT_FOUND,
                    "There is no probe ${error.id}.",
                    mapOf(
                        "id" to error.id.toString(),
                    ),
                )
            is ProbeError.Conflict -> GrpcError(Status.Code.ALREADY_EXISTS, CONFLICT, error.reason, mapOf("reason" to error.reason))
        }

    override fun decode(error: GrpcError): Either<GrpcDecodeError, ProbeError> =
        either {
            when (error.code) {
                NOT_FOUND ->
                    ProbeError.NotFound(
                        ensureNotNull(error.fields["id"]?.toLongOrNull()) { GrpcDecodeError.MalformedField(NOT_FOUND, "id") },
                    )
                CONFLICT ->
                    ProbeError.Conflict(
                        ensureNotNull(error.fields["reason"]) { GrpcDecodeError.MalformedField(CONFLICT, "reason") },
                    )
                else -> raise(GrpcDecodeError.UnknownCode(error.code))
            }
        }
}

class DomainErrorTest
    @Autowired
    constructor(
        private val channels: InternalChannels,
        private val tokens: ServiceTokenCache,
    ) : GrpcChassisTest() {
        @Test
        fun `a domain error raised on the server arrives as the same sealed error on the client`() =
            runBlocking<Unit> {
                val stub = internalProbe(channels)
                awaitServiceToken(tokens)

                val notFound =
                    call(ProbeErrors) {
                        stub.fail(
                            failRequest {
                                kind = ProbeErrors.NOT_FOUND
                                id = 42
                            },
                        )
                    }
                val conflict =
                    call(ProbeErrors) {
                        stub.fail(
                            failRequest {
                                kind = ProbeErrors.CONFLICT
                                id = 7
                            },
                        )
                    }

                assertEquals(ProbeError.NotFound(42).left(), notFound)
                assertEquals(ProbeError.Conflict("probe 7 already exists").left(), conflict)
            }

        @Test
        fun `a call that succeeds is Right`() =
            runBlocking<Unit> {
                val stub = internalProbe(channels)
                awaitServiceToken(tokens)

                assertEquals(failResponse {}.right(), call(ProbeErrors) { stub.fail(failRequest { kind = "none" }) })
            }

        @Test
        fun `a code the codec does not know is thrown, not returned`() =
            runBlocking<Unit> {
                val stub = internalProbe(channels)
                awaitServiceToken(tokens)

                val thrown = assertFailsWith<StatusException> { call(ProbeErrors) { stub.fail(failRequest { kind = UNKNOWN_CODE }) } }

                assertEquals(Status.Code.FAILED_PRECONDITION, thrown.status.code)
            }

        @Test
        fun `a bare INTERNAL is thrown, not returned`() =
            runBlocking<Unit> {
                val stub = internalProbe(channels)
                awaitServiceToken(tokens)

                val thrown =
                    assertFailsWith<StatusException> {
                        call<ProbeError, FailResponse>(ProbeErrors) {
                            stub.fail(
                                failRequest {
                                    kind =
                                        BUG
                                },
                            )
                        }
                    }

                assertEquals(Status.Code.INTERNAL, thrown.status.code)
            }
    }
