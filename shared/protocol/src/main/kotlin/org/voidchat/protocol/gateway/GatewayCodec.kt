package org.voidchat.protocol.gateway

import arrow.core.Either
import arrow.core.raise.Raise
import arrow.core.raise.either
import arrow.core.raise.ensure
import arrow.core.raise.ensureNotNull
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.intOrNull
import kotlinx.serialization.json.longOrNull
import org.voidchat.protocol.ProtocolJson

/**
 * Reads the frames clients send and writes the frames the server sends. A frame is a JSON object
 * `{"op": ..., "d": ..., "s": ..., "t": ...}`: [Op] code, payload, sequence number and event type, the last two only
 * set on DISPATCH.
 */
object GatewayCodec {
    /** The largest frame a client may send, in UTF-8 bytes. */
    const val MAX_CLIENT_FRAME_BYTES: Int = 4096

    /** [text], a frame from a client, as a [ClientFrame], or why it is not one. */
    fun decode(text: String): Either<DecodeError, ClientFrame> =
        either {
            ensure(!tooLarge(text)) { DecodeError.TooLarge }
            val frame = frameOf(text)
            when (val op = opOf(frame)) {
                Op.IDENTIFY -> identify(fieldsOf(op, frame["d"]))
                Op.HEARTBEAT -> heartbeat(frame["d"])
                Op.RESUME -> resume(fieldsOf(op, frame["d"]))
                Op.DISPATCH, Op.RECONNECT, Op.INVALID_SESSION, Op.HELLO, Op.HEARTBEAT_ACK -> raise(DecodeError.ServerOnlyOp(op))
            }
        }

    /** HELLO, the first frame on a connection. */
    fun hello(heartbeatIntervalMs: Long): String =
        frame(Op.HELLO, ProtocolJson.encodeToJsonElement(HelloDto.serializer(), HelloDto(heartbeatIntervalMs)))

    /** HEARTBEAT_ACK, the answer to a heartbeat. */
    fun heartbeatAck(): String = frame(Op.HEARTBEAT_ACK, JsonNull)

    /** INVALID_SESSION: identify again, or resume when [resumable]. */
    fun invalidSession(resumable: Boolean): String = frame(Op.INVALID_SESSION, JsonPrimitive(resumable))

    /** RECONNECT: connect again and resume. */
    fun reconnect(): String = frame(Op.RECONNECT, JsonNull)

    /**
     * DISPATCH of event [type] with sequence number [seq]. [json] is the event's ready-made JSON, which fanout
     * renders once for every recipient; it is spliced in as `d` as it is, without being parsed again, so it must be
     * one valid JSON value.
     */
    fun dispatch(
        seq: Long,
        type: String,
        json: String,
    ): String = """{"op":${Op.DISPATCH.code},"d":$json,"s":$seq,"t":${JsonPrimitive(type)}}"""

    private fun frame(
        op: Op,
        d: JsonElement,
    ): String = """{"op":${op.code},"d":$d,"s":null,"t":null}"""

    // A UTF-16 unit never takes less than one byte in UTF-8, so a long text is turned away before it is encoded.
    private fun tooLarge(text: String): Boolean =
        text.length > MAX_CLIENT_FRAME_BYTES || text.encodeToByteArray().size > MAX_CLIENT_FRAME_BYTES

    private fun Raise<DecodeError>.frameOf(text: String): JsonObject {
        val element = Either.catch { ProtocolJson.parseToJsonElement(text) }.mapLeft { DecodeError.NotJson }.bind()
        return ensureNotNull(element as? JsonObject) { DecodeError.BadFrame("a frame is a JSON object") }
    }

    private fun Raise<DecodeError>.opOf(frame: JsonObject): Op {
        val code = ensureNotNull(number(frame["op"])?.intOrNull) { DecodeError.BadFrame("op must be an integer") }
        return ensureNotNull(Op.of(code)) { DecodeError.UnknownOp(code) }
    }

    private fun Raise<DecodeError>.identify(d: JsonObject): ClientFrame.Identify =
        ClientFrame.Identify(token = text(Op.IDENTIFY, d, "token"))

    private fun Raise<DecodeError>.heartbeat(d: JsonElement?): ClientFrame.Heartbeat =
        ClientFrame.Heartbeat(seq = if (d == null || d is JsonNull) null else sequence(Op.HEARTBEAT, d, "d"))

    private fun Raise<DecodeError>.resume(d: JsonObject): ClientFrame.Resume =
        ClientFrame.Resume(
            token = text(Op.RESUME, d, "token"),
            sessionId = text(Op.RESUME, d, "session_id"),
            seq = sequence(Op.RESUME, d["seq"], "seq"),
        )

    private fun Raise<DecodeError>.fieldsOf(
        op: Op,
        d: JsonElement?,
    ): JsonObject = ensureNotNull(d as? JsonObject) { DecodeError.BadPayload(op, "d must be an object") }

    private fun Raise<DecodeError>.text(
        op: Op,
        fields: JsonObject,
        name: String,
    ): String {
        val value = (fields[name] as? JsonPrimitive)?.takeIf { it.isString }?.content
        return ensureNotNull(value?.takeIf { it.isNotBlank() }) { DecodeError.BadPayload(op, "$name must be a non-blank string") }
    }

    private fun Raise<DecodeError>.sequence(
        op: Op,
        element: JsonElement?,
        name: String,
    ): Long {
        val value = number(element)?.longOrNull?.takeIf { it >= 0 }
        return ensureNotNull(value) { DecodeError.BadPayload(op, "$name must be a non-negative integer") }
    }

    // A quoted "5" would read as a number too, so strings are left out; true, false and null read as no number.
    private fun number(element: JsonElement?): JsonPrimitive? = (element as? JsonPrimitive)?.takeUnless { it.isString }
}
