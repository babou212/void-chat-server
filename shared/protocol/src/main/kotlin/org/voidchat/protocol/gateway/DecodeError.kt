package org.voidchat.protocol.gateway

/** Why a client frame could not be decoded. Each one ends the connection with the code [closeCodeOf] gives. */
sealed interface DecodeError {
    /** The frame is not JSON. */
    data object NotJson : DecodeError

    /** The frame is longer than [GatewayCodec.MAX_CLIENT_FRAME_BYTES] in UTF-8. */
    data object TooLarge : DecodeError

    /** The frame is JSON but not a frame: not an object, or without an integer `op`. */
    data class BadFrame(
        val reason: String,
    ) : DecodeError

    /** No op has the code [op]. */
    data class UnknownOp(
        val op: Int,
    ) : DecodeError

    /** [op] exists but only the server sends it. */
    data class ServerOnlyOp(
        val op: Op,
    ) : DecodeError

    /** The frame's `d` does not fit [op]; [reason] names the field and never repeats its value. */
    data class BadPayload(
        val op: Op,
        val reason: String,
    ) : DecodeError
}

/** The close code the gateway answers [error] with: 4001 for an op a client may not send, 4002 for the rest. */
fun closeCodeOf(error: DecodeError): CloseCode =
    when (error) {
        is DecodeError.UnknownOp, is DecodeError.ServerOnlyOp -> CloseCode.UNKNOWN_OPCODE
        DecodeError.NotJson, DecodeError.TooLarge, is DecodeError.BadFrame, is DecodeError.BadPayload -> CloseCode.DECODE_ERROR
    }
