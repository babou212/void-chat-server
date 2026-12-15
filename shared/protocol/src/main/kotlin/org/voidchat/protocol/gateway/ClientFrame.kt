package org.voidchat.protocol.gateway

/** A frame a client may send, as [GatewayCodec.decode] reads it. Everything else a client does goes through REST. */
sealed interface ClientFrame {
    /** Op 2: start a session with [token], the same access token the REST API takes. */
    data class Identify(
        val token: String,
    ) : ClientFrame {
        override fun toString() = "Identify(token=<redacted>)"
    }

    /** Op 1: the client is alive. [seq] is the last sequence number it received, or null before the first. */
    data class Heartbeat(
        val seq: Long?,
    ) : ClientFrame

    /** Op 6: pick up session [sessionId] on the node that issued it, replaying the events after [seq]. */
    data class Resume(
        val token: String,
        val sessionId: String,
        val seq: Long,
    ) : ClientFrame {
        override fun toString() = "Resume(token=<redacted>, sessionId=$sessionId, seq=$seq)"
    }
}
