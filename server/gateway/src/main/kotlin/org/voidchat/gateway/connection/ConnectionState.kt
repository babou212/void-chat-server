package org.voidchat.gateway.connection

import arrow.core.Either
import arrow.core.flatMap
import arrow.core.left
import arrow.core.right
import org.voidchat.gateway.node.IdentifyRefused
import org.voidchat.gateway.node.InvalidSession
import org.voidchat.gateway.session.SessionId
import org.voidchat.protocol.gateway.ClientFrame
import org.voidchat.protocol.gateway.CloseCode
import org.voidchat.protocol.gateway.GatewayCodec
import org.voidchat.protocol.gateway.closeCodeOf

/** Where a connection stands in the protocol. */
sealed interface ConnectionState {
    /** HELLO was sent; only IDENTIFY and RESUME are accepted. Also where a failed RESUME leaves it. */
    data object AwaitingIdentify : ConnectionState

    /** The connection carries session [sessionId]; only heartbeats are accepted. */
    data class Identified(
        val sessionId: SessionId,
    ) : ConnectionState

    /** The server is closing it; whatever still arrives is ignored. */
    data object Closing : ConnectionState
}

/** A WebSocket message from a client, reduced to what the protocol looks at. */
sealed interface Inbound {
    data class Text(
        val text: String,
    ) : Inbound

    /** Clients send text frames only. */
    data object Binary : Inbound

    /** A ping or a pong, which the transport answers. */
    data object Control : Inbound
}

/** What the connection does with a frame it accepted. */
sealed interface ConnectionStep {
    data class Identify(
        val token: String,
    ) : ConnectionStep {
        override fun toString() = "Identify(token=<redacted>)"
    }

    data class Resume(
        val token: String,
        val sessionId: SessionId,
        val seq: Long,
    ) : ConnectionStep {
        override fun toString() = "Resume(token=<redacted>, sessionId=$sessionId, seq=$seq)"
    }

    /** Answer with HEARTBEAT_ACK. */
    data object Heartbeat : ConnectionStep

    /** Nothing to do. */
    data object Ignore : ConnectionStep
}

/**
 * The step [inbound] calls for on a connection in [state], or the code to close it with: a frame that cannot be
 * decoded with [closeCodeOf] (4001 for an op a client may not send, 4002 for the rest, binary frames included), and
 * the rules of [onFrame] for one that can.
 */
fun onInbound(
    state: ConnectionState,
    inbound: Inbound,
): Either<CloseCode, ConnectionStep> =
    when {
        state is ConnectionState.Closing -> ConnectionStep.Ignore.right()

        else ->
            when (inbound) {
                is Inbound.Text -> GatewayCodec.decode(inbound.text).mapLeft(::closeCodeOf).flatMap { frame -> onFrame(state, frame) }
                Inbound.Binary -> CloseCode.DECODE_ERROR.left()
                Inbound.Control -> ConnectionStep.Ignore.right()
            }
    }

/**
 * The step [frame] calls for on a connection in [state], or the code to close it with: anything but IDENTIFY or
 * RESUME first closes with 4003, heartbeats included; IDENTIFY or RESUME on a connection that has a session closes
 * with 4005.
 */
fun onFrame(
    state: ConnectionState,
    frame: ClientFrame,
): Either<CloseCode, ConnectionStep> =
    when (state) {
        ConnectionState.AwaitingIdentify ->
            when (frame) {
                is ClientFrame.Identify -> ConnectionStep.Identify(frame.token).right()
                is ClientFrame.Resume -> ConnectionStep.Resume(frame.token, SessionId(frame.sessionId), frame.seq).right()
                is ClientFrame.Heartbeat -> CloseCode.NOT_AUTHENTICATED.left()
            }

        is ConnectionState.Identified ->
            when (frame) {
                is ClientFrame.Heartbeat -> ConnectionStep.Heartbeat.right()
                is ClientFrame.Identify, is ClientFrame.Resume -> CloseCode.ALREADY_AUTHENTICATED.left()
            }

        ConnectionState.Closing -> ConnectionStep.Ignore.right()
    }

/** What a connection does after IDENTIFY or RESUME: close with [Close.code], or go on in a state. */
sealed interface Reply {
    /** Close the socket with [code]. */
    data class Close(
        val code: CloseCode,
    ) : Reply

    /** Go on in [state], after sending [frame] if there is one. */
    data class Continue(
        val state: ConnectionState,
        val frame: String? = null,
    ) : Reply
}

/**
 * What follows IDENTIFY, given its [outcome]: the token was not accepted, or it was and the node answered. A token
 * that is not accepted closes with 4004, a session the node refused with the code [closeCode] gives, and a new
 * session makes the connection [ConnectionState.Identified].
 */
fun afterIdentify(outcome: Either<AuthenticationFailure, Either<IdentifyRefused, SessionId>>): Reply =
    outcome.fold(
        ifLeft = { Reply.Close(CloseCode.AUTHENTICATION_FAILED) },
        ifRight = { identified ->
            identified.fold(
                ifLeft = { refused -> Reply.Close(refused.closeCode()) },
                ifRight = { sessionId -> Reply.Continue(ConnectionState.Identified(sessionId)) },
            )
        },
    )

/**
 * What follows RESUME, given its [outcome]: the token was not accepted, or it was and the node answered. A token that
 * is not accepted closes with 4004. A session that cannot be resumed gets INVALID_SESSION, not resumable, and the
 * connection awaits IDENTIFY again; a resumed one makes it [ConnectionState.Identified].
 */
fun afterResume(outcome: Either<AuthenticationFailure, Either<InvalidSession, SessionId>>): Reply =
    outcome.fold(
        ifLeft = { Reply.Close(CloseCode.AUTHENTICATION_FAILED) },
        ifRight = { resumed ->
            resumed.fold(
                ifLeft = { Reply.Continue(ConnectionState.AwaitingIdentify, GatewayCodec.invalidSession(resumable = false)) },
                ifRight = { sessionId -> Reply.Continue(ConnectionState.Identified(sessionId)) },
            )
        },
    )

/**
 * The code a socket is closed with when the node made it no session. Each reason is the server's, not the client's,
 * so each is 4000, after which the client connects and identifies again.
 */
fun IdentifyRefused.closeCode(): CloseCode =
    when (this) {
        IdentifyRefused.NoSlot,
        IdentifyRefused.ConnectionGone,
        IdentifyRefused.Unrouted,
        IdentifyRefused.FellBehind,
        -> CloseCode.UNKNOWN_ERROR
    }
