package org.voidchat.gateway.testing

import arrow.core.Either
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.future.await
import kotlinx.coroutines.withTimeoutOrNull
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.int
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.longOrNull
import kotlinx.serialization.json.put
import kotlinx.serialization.json.putJsonObject
import org.voidchat.protocol.ProtocolJson
import org.voidchat.protocol.gateway.DispatchTypes
import org.voidchat.protocol.gateway.Op
import org.voidchat.protocol.gateway.ReadyDto
import java.net.URI
import java.net.http.HttpClient
import java.net.http.WebSocket
import java.net.http.WebSocketHandshakeException
import java.nio.ByteBuffer
import java.util.concurrent.CompletionStage
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicReference
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds
import kotlin.time.toJavaDuration

/**
 * A frame from the server as a client reads it: [op] code, payload [d] ([JsonNull] when there is none), and on
 * DISPATCH the sequence number [s] and event type [t].
 */
data class GatewayFrame(
    val op: Int,
    val d: JsonElement,
    val s: Long?,
    val t: String?,
) {
    val isDispatch: Boolean get() = op == Op.DISPATCH.code

    companion object {
        /** Reads a frame's [text]. Text that is not a frame is a server bug and throws. */
        fun parse(text: String): GatewayFrame {
            val fields = ProtocolJson.parseToJsonElement(text).jsonObject
            return GatewayFrame(
                op = fields.getValue("op").jsonPrimitive.int,
                d = fields["d"] ?: JsonNull,
                s = (fields["s"] as? JsonPrimitive)?.longOrNull,
                t = (fields["t"] as? JsonPrimitive)?.takeIf { it.isString }?.content,
            )
        }
    }
}

/** The server answered the WebSocket handshake with [status] instead of switching protocols. */
data class HandshakeRefused(
    val status: Int,
)

/**
 * A gateway client for tests, on the JDK's [WebSocket], which sends no Origin header unless asked to, as the apps
 * do not. It sends frames when told and queues what the server sends, so a test reads frames in order with
 * [nextFrame] and [nextDispatch], and the close code with [awaitClose].
 *
 * ~~~
 * TestGatewayClient.connect(URI("ws://localhost:$port/gateway")).getOrElse { error("Refused: $it") }.use { client ->
 *     val hello = client.nextFrame()
 *     val ready = client.identify(TestIssuer.shared.token(userId = 42))
 *     val event = client.nextDispatch()
 * }
 * ~~~
 *
 * It tracks the last sequence number it received, as a real client does for heartbeats and RESUME. Reading can be
 * paused, which stops the client taking frames off the socket, to play a client too slow to keep up.
 */
class TestGatewayClient private constructor(
    private val socket: WebSocket,
    private val inbox: Inbox,
) : AutoCloseable {
    /** The sequence number of the last DISPATCH received, or null before the first. */
    val lastSeq: Long? get() = inbox.lastSeq.get()

    /** The next frame, or an [AssertionError] if the server closes the socket or sends nothing within [timeout]. */
    suspend fun nextFrame(timeout: Duration = DEFAULT_TIMEOUT): GatewayFrame =
        nextFrameOrNull(timeout) ?: throw AssertionError("No frame from the gateway within $timeout")

    /** The next frame, or null if none arrives within [timeout]. An [AssertionError] if the server closes the socket. */
    suspend fun nextFrameOrNull(timeout: Duration = DEFAULT_TIMEOUT): GatewayFrame? =
        when (val event = withTimeoutOrNull(timeout) { inbox.events.receiveCatching().getOrNull() ?: Event.Ended }) {
            null -> null
            is Event.Frame -> event.frame
            is Event.Closed -> throw AssertionError("The gateway closed the socket with ${event.code} instead of sending a frame")
            Event.Ended -> throw AssertionError("The socket is closed (${inbox.closeCode.get() ?: ABNORMAL_CLOSURE})")
        }

    /** The next DISPATCH, skipping the frames in between, such as HELLO and HEARTBEAT_ACK. */
    suspend fun nextDispatch(timeout: Duration = DEFAULT_TIMEOUT): GatewayFrame {
        val frame = nextFrame(timeout)
        return if (frame.isDispatch) frame else nextDispatch(timeout)
    }

    /** Sends IDENTIFY with [token] and returns the data of READY, skipping the frames before it. */
    suspend fun identify(
        token: String,
        timeout: Duration = DEFAULT_TIMEOUT,
    ): ReadyDto {
        sendText(identifyFrame(token))
        val ready = nextDispatch(timeout)
        if (ready.t != DispatchTypes.READY) throw AssertionError("Expected READY after IDENTIFY, got $ready")
        return ProtocolJson.decodeFromJsonElement(ReadyDto.serializer(), ready.d)
    }

    /** Sends RESUME of [sessionId] after sequence number [seq], with [token]. The replay follows as frames. */
    suspend fun resume(
        token: String,
        sessionId: String,
        seq: Long,
    ) = sendText(resumeFrame(token, sessionId, seq))

    /** Sends HEARTBEAT with [seq], by default the last sequence number received. */
    suspend fun heartbeat(seq: Long? = lastSeq) = sendText(heartbeatFrame(seq))

    /** Sends [text] as one text frame, whatever it holds. */
    suspend fun sendText(text: String) {
        socket.sendText(text, true).await()
    }

    /** Sends [bytes] as one binary frame. */
    suspend fun sendBinary(bytes: ByteArray) {
        socket.sendBinary(ByteBuffer.wrap(bytes), true).await()
    }

    /** Stops taking frames off the socket, so they back up in the network and on the server. */
    fun pauseReading() = inbox.pause()

    /** Takes frames off the socket again. */
    fun resumeReading() = inbox.resume(socket)

    /** Cuts the connection without a close frame, as a lost network does. */
    fun drop() = socket.abort()

    /**
     * The code the server closed the socket with, skipping any frames before it; [ABNORMAL_CLOSURE] if the
     * connection ended without a close frame. Reading resumes if it was paused. An [AssertionError] if the socket is
     * still open after [timeout].
     */
    suspend fun awaitClose(timeout: Duration = DEFAULT_TIMEOUT): Int {
        resumeReading()
        return withTimeoutOrNull(timeout) { closeCode() } ?: throw AssertionError("The gateway did not close the socket within $timeout")
    }

    override fun close() = socket.abort()

    private tailrec suspend fun closeCode(): Int =
        when (val event = inbox.events.receiveCatching().getOrNull()) {
            is Event.Frame -> closeCode()
            is Event.Closed -> event.code
            Event.Ended, null -> inbox.closeCode.get() ?: ABNORMAL_CLOSURE
        }

    companion object {
        /** The code reported when a connection ended without a close frame. */
        const val ABNORMAL_CLOSURE: Int = 1006

        val DEFAULT_TIMEOUT: Duration = 10.seconds

        private val http: HttpClient by lazy { HttpClient.newHttpClient() }

        /**
         * Opens a WebSocket to [url] with [headers] added to the handshake: the connected client, or the status the
         * server refused the handshake with. Other failures, such as nothing listening, throw.
         */
        suspend fun connect(
            url: URI,
            headers: Map<String, String> = emptyMap(),
            timeout: Duration = DEFAULT_TIMEOUT,
        ): Either<HandshakeRefused, TestGatewayClient> {
            val inbox = Inbox()
            val builder =
                headers.entries.fold(http.newWebSocketBuilder().connectTimeout(timeout.toJavaDuration())) { builder, (name, value) ->
                    builder.header(name, value)
                }
            return Either
                .catchOrThrow<WebSocketHandshakeException, WebSocket> { builder.buildAsync(url, inbox).await() }
                .mapLeft { refused -> HandshakeRefused(refused.response.statusCode()) }
                .map { socket -> TestGatewayClient(socket, inbox) }
        }

        /** IDENTIFY with [token]. */
        fun identifyFrame(token: String): String =
            buildJsonObject {
                put("op", Op.IDENTIFY.code)
                putJsonObject("d") { put("token", token) }
            }.toString()

        /** RESUME of [sessionId] after [seq] with [token]. */
        fun resumeFrame(
            token: String,
            sessionId: String,
            seq: Long,
        ): String =
            buildJsonObject {
                put("op", Op.RESUME.code)
                putJsonObject("d") {
                    put("token", token)
                    put("session_id", sessionId)
                    put("seq", seq)
                }
            }.toString()

        /** HEARTBEAT with [seq]. */
        fun heartbeatFrame(seq: Long?): String =
            buildJsonObject {
                put("op", Op.HEARTBEAT.code)
                put("d", seq)
            }.toString()
    }
}

/** What happened on the socket, in order. */
private sealed interface Event {
    data class Frame(
        val frame: GatewayFrame,
    ) : Event

    data class Closed(
        val code: Int,
    ) : Event

    /** The socket ended; every event before it has been read. */
    data object Ended : Event
}

/**
 * Receives the socket's messages on the JDK's threads, one at a time, and queues them as [Event]s. Asks for the
 * next message only while reading is not paused.
 */
private class Inbox : WebSocket.Listener {
    val events = Channel<Event>(Channel.UNLIMITED)
    val lastSeq = AtomicReference<Long?>(null)
    val closeCode = AtomicReference<Int?>(null)
    private val partial = AtomicReference("")
    private val paused = AtomicBoolean(false)

    fun pause() = paused.set(true)

    fun resume(socket: WebSocket) {
        if (paused.getAndSet(false)) socket.request(1)
    }

    override fun onOpen(webSocket: WebSocket) = webSocket.request(1)

    override fun onText(
        webSocket: WebSocket,
        data: CharSequence,
        last: Boolean,
    ): CompletionStage<*>? {
        if (last) {
            val frame = GatewayFrame.parse(partial.getAndSet("") + data)
            if (frame.isDispatch) lastSeq.set(frame.s)
            events.trySend(Event.Frame(frame))
        } else {
            partial.updateAndGet { it + data }
        }
        if (!paused.get()) webSocket.request(1)
        return null
    }

    override fun onBinary(
        webSocket: WebSocket,
        data: ByteBuffer,
        last: Boolean,
    ): CompletionStage<*>? {
        if (!paused.get()) webSocket.request(1)
        return null
    }

    override fun onClose(
        webSocket: WebSocket,
        statusCode: Int,
        reason: String,
    ): CompletionStage<*>? {
        closeCode.set(statusCode)
        events.trySend(Event.Closed(statusCode))
        events.close()
        return null
    }

    override fun onError(
        webSocket: WebSocket,
        error: Throwable,
    ) {
        events.close()
    }
}
