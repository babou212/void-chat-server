package org.voidchat.common.grpc

import arrow.core.left
import arrow.core.right
import io.grpc.Status
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull

/** How domain errors cross gRPC, without a call: the status they travel as, and a codec's decode. */
class GrpcErrorRulesTest {
    @Test
    fun `an error survives a round trip through a status`() {
        val error = GrpcError(Status.Code.NOT_FOUND, "probe_not_found", "There is no probe 1.", mapOf("id" to "1"))

        assertEquals(error, grpcErrorOf(error.toStatusException()))
    }

    @Test
    fun `a status that is not ours is no domain error`() {
        assertNull(grpcErrorOf(Status.INTERNAL.asException()))
        assertNull(grpcErrorOf(Status.NOT_FOUND.withDescription("plain").asRuntimeException()))
        assertNull(grpcErrorOf(IllegalStateException("a bug")))
    }

    @Test
    fun `a codec decodes what it encodes`() {
        val errors = listOf(ProbeError.NotFound(42), ProbeError.Conflict("probe 7 already exists"))

        assertEquals(errors.map { it.right() }, errors.map { ProbeErrors.decode(ProbeErrors.encode(it)) })
    }

    @Test
    fun `a code the codec does not know is UnknownCode, and a missing or malformed field is MalformedField`() {
        val unknown = GrpcError(Status.Code.FAILED_PRECONDITION, "probe_other", "Other.")
        val badId = GrpcError(Status.Code.NOT_FOUND, ProbeErrors.NOT_FOUND, "There is no probe x.", mapOf("id" to "x"))
        val noReason = GrpcError(Status.Code.ALREADY_EXISTS, ProbeErrors.CONFLICT, "Conflict.")

        assertEquals(GrpcDecodeError.UnknownCode("probe_other").left(), ProbeErrors.decode(unknown))
        assertEquals(GrpcDecodeError.MalformedField(ProbeErrors.NOT_FOUND, "id").left(), ProbeErrors.decode(badId))
        assertEquals(GrpcDecodeError.MalformedField(ProbeErrors.CONFLICT, "reason").left(), ProbeErrors.decode(noReason))
    }
}
