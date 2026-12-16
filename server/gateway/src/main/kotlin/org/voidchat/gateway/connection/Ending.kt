package org.voidchat.gateway.connection

import org.voidchat.protocol.gateway.CloseCode

/** Why the server closes a socket, and the [code] its close frame carries. */
sealed interface CloseReason {
    val code: Int

    /** A rule of the protocol, with one of its [CloseCode]s. */
    data class Protocol(
        val closeCode: CloseCode,
    ) : CloseReason {
        override val code: Int get() = closeCode.code
    }

    /** The session moved to another socket by RESUME, so this one is done: 1000, normal closure. */
    data object Moved : CloseReason {
        override val code: Int = NORMAL_CLOSURE
    }

    /** The node lost its slot and is starting over, and RECONNECT was sent first: 1012, service restart. */
    data object Restarting : CloseReason {
        override val code: Int = SERVICE_RESTART
    }
}

/** How a socket's [OutboundQueue] ends. */
sealed interface Ending {
    /** The server closes the socket for [reason], after the frames already queued. */
    data class Close(
        val reason: CloseReason,
    ) : Ending

    /** The socket is already gone: there is nobody to send a close frame to. */
    data object Gone : Ending
}

private const val NORMAL_CLOSURE = 1000
private const val SERVICE_RESTART = 1012
