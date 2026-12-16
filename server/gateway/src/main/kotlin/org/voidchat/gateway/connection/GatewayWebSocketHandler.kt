package org.voidchat.gateway.connection

import arrow.core.Either
import arrow.core.getOrElse
import kotlinx.coroutines.async
import kotlinx.coroutines.cancelChildren
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.flow.fold
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.launch
import kotlinx.coroutines.reactive.asFlow
import kotlinx.coroutines.reactor.asFlux
import kotlinx.coroutines.reactor.awaitSingleOrNull
import kotlinx.coroutines.reactor.mono
import kotlinx.coroutines.withTimeoutOrNull
import org.slf4j.LoggerFactory
import org.springframework.web.reactive.socket.CloseStatus
import org.springframework.web.reactive.socket.WebSocketHandler
import org.springframework.web.reactive.socket.WebSocketMessage
import org.springframework.web.reactive.socket.WebSocketSession
import org.voidchat.gateway.GatewayTelemetry
import org.voidchat.gateway.node.GatewayNode
import org.voidchat.gateway.session.ConnectionId
import org.voidchat.protocol.gateway.CloseCode
import org.voidchat.protocol.gateway.GatewayCodec
import reactor.core.publisher.Mono
import java.util.concurrent.atomic.AtomicLong
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds

/**
 * One gateway connection per WebSocket: HELLO first, then the protocol as [onInbound] rules it. IDENTIFY and RESUME
 * are checked by [authenticator] and carried out by [node], and [afterIdentify] and [afterResume] turn the outcome into
 * the [Reply] this handler carries out. When the token cannot be checked or the node cannot be reached, the socket is
 * closed with 4000.
 *
 * Frames go out through the connection's [OutboundQueue], which the node fills too. A queue that overflows closes the
 * socket with 4008; a connection silent for 1.5 heartbeat intervals is closed with 4009. Whenever the socket ends or
 * the server starts closing it, the node detaches its session at once, so it stays resumable for the resume window.
 */
class GatewayWebSocketHandler(
    private val node: GatewayNode,
    private val authenticator: Authenticator,
    private val settings: Settings,
    private val telemetry: GatewayTelemetry,
    private val connectionIds: AtomicLong = AtomicLong(),
) : WebSocketHandler {
    /**
     * The interval clients must heartbeat at, how many frames may wait for a slow client, and how long a closing
     * socket gets to take its last frames and the close frame.
     */
    data class Settings(
        val heartbeatInterval: Duration,
        val outboundQueueLimit: Int,
        val closeGrace: Duration = 30.seconds,
    ) {
        /** How long a connection may stay silent. */
        val heartbeatTimeout: Duration get() = heartbeatInterval * HEARTBEAT_GRACE
    }

    /** A socket's id, its outgoing frames, and the signal that it is alive. */
    private data class Connection(
        val id: ConnectionId,
        val output: OutboundQueue,
        val beats: Channel<Unit>,
    ) {
        fun beat() = beats.trySend(Unit)

        /** Queues [frame], closing with 4008 if the client has fallen too far behind. */
        fun send(frame: String) {
            if (output.offer(frame) == Offer.FULL) close(CloseCode.RATE_LIMITED)
        }

        /** Closes with [code], after the frames already queued. */
        fun close(code: CloseCode) = output.close(Ending.Close(CloseReason.Protocol(code)))
    }

    override fun handle(session: WebSocketSession): Mono<Void> = mono { serve(session) }.then()

    private suspend fun serve(session: WebSocketSession) =
        coroutineScope {
            val connection =
                Connection(
                    ConnectionId(connectionIds.incrementAndGet()),
                    OutboundQueue(settings.outboundQueueLimit),
                    Channel(Channel.CONFLATED),
                )
            connection.send(GatewayCodec.hello(settings.heartbeatInterval.inWholeMilliseconds))
            node.connected(connection.id, connection.output)
            val writing =
                async {
                    Either
                        .catch {
                            session
                                .send(
                                    connection.output
                                        .frames()
                                        .map(session::textMessage)
                                        .asFlux(),
                                ).awaitSingleOrNull()
                        }.onLeft { failure -> log.debug("Could not write to connection {}", connection.id, failure) }
                }
            val reading = launch { read(session, connection) }
            launch { watch(connection) }
            val ending = connection.output.closed()
            node.disconnected(connection.id)
            withTimeoutOrNull(settings.closeGrace) {
                writing.await()
                if (ending is Ending.Close) close(session, ending.reason)
                reading.join()
            }
            coroutineContext.cancelChildren()
        }

    /** Handles the client's frames in order until the socket ends, then marks the connection gone. */
    private suspend fun read(
        session: WebSocketSession,
        connection: Connection,
    ) {
        Either
            .catch {
                session
                    .receive()
                    .map(::inboundOf)
                    .asFlow()
                    .fold<Inbound, ConnectionState>(ConnectionState.AwaitingIdentify) { state, inbound -> step(connection, state, inbound) }
            }.onLeft { failure -> log.debug("Connection {} ended with an error", connection.id, failure) }
        connection.output.close(Ending.Gone)
    }

    private suspend fun step(
        connection: Connection,
        state: ConnectionState,
        inbound: Inbound,
    ): ConnectionState =
        onInbound(state, inbound).fold(
            ifLeft = { code -> carryOut(connection, Reply.Close(code)) },
            ifRight = { step ->
                when (step) {
                    ConnectionStep.Ignore -> {
                        state
                    }

                    ConnectionStep.Heartbeat -> {
                        connection.beat()
                        connection.send(GatewayCodec.heartbeatAck())
                        state
                    }

                    is ConnectionStep.Identify -> {
                        connection.beat()
                        carryOut(connection, answer(connection, step) { identify(connection, step) })
                    }

                    is ConnectionStep.Resume -> {
                        connection.beat()
                        carryOut(connection, answer(connection, step) { resume(connection, step) })
                    }
                }
            },
        )

    /** IDENTIFY's outcome: the token's check, then, if it passed, the node's answer. */
    private suspend fun identify(
        connection: Connection,
        step: ConnectionStep.Identify,
    ): Reply = afterIdentify(authenticator.authenticate(step.token).map { principal -> node.identify(connection.id, principal.userId) })

    /** RESUME's outcome: the token's check, then, if it passed, the node's answer. */
    private suspend fun resume(
        connection: Connection,
        step: ConnectionStep.Resume,
    ): Reply =
        afterResume(
            authenticator.authenticate(step.token).map { principal ->
                node.resume(connection.id, principal.userId, step.sessionId, step.seq)
            },
        )

    /**
     * The reply [gather] makes for [step], or a close with 4000 if it throws: identity's key set or the node could not
     * be reached, which is the server's failure, not the client's.
     */
    private suspend fun answer(
        connection: Connection,
        step: ConnectionStep,
        gather: suspend () -> Reply,
    ): Reply =
        Either.catch { gather() }.getOrElse { failure ->
            log.warn("Could not carry out {} on connection {}", step, connection.id, failure)
            Reply.Close(CloseCode.UNKNOWN_ERROR)
        }

    /** Carries out [reply] on [connection]: the frame is sent, or the socket closed. The connection's next state. */
    private fun carryOut(
        connection: Connection,
        reply: Reply,
    ): ConnectionState =
        when (reply) {
            is Reply.Close -> {
                connection.close(reply.code)
                ConnectionState.Closing
            }

            is Reply.Continue -> {
                reply.frame?.let(connection::send)
                reply.state
            }
        }

    private tailrec suspend fun watch(connection: Connection) {
        val beat = withTimeoutOrNull(settings.heartbeatTimeout) { connection.beats.receive() }
        if (beat == null) connection.close(CloseCode.SESSION_TIMED_OUT) else watch(connection)
    }

    private suspend fun close(
        session: WebSocketSession,
        reason: CloseReason,
    ) {
        Either
            .catch { session.close(CloseStatus(reason.code)).awaitSingleOrNull() }
            .onLeft { failure -> log.debug("Could not send close {}", reason.code, failure) }
        telemetry.closed(reason.code)
    }

    private companion object {
        const val HEARTBEAT_GRACE = 1.5
        val log = LoggerFactory.getLogger(GatewayWebSocketHandler::class.java)
    }
}

/** [message] as the protocol sees it. A text payload is read here, before the transport releases its buffer. */
fun inboundOf(message: WebSocketMessage): Inbound =
    when (message.type) {
        WebSocketMessage.Type.TEXT -> Inbound.Text(message.payloadAsText)
        WebSocketMessage.Type.BINARY -> Inbound.Binary
        WebSocketMessage.Type.PING, WebSocketMessage.Type.PONG -> Inbound.Control
    }
