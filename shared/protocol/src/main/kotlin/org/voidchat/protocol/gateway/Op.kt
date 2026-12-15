package org.voidchat.protocol.gateway

/**
 * The `op` of a gateway frame. Clients send [HEARTBEAT], [IDENTIFY] and [RESUME]; the others come only from the
 * server. Presence updates (3) and guild subscriptions (14) are added by the tickets that build them.
 */
enum class Op(
    val code: Int,
) {
    /** An event, named by the frame's `t` and numbered by its `s`. */
    DISPATCH(0),

    /** The client is alive; carries the last sequence number it received. */
    HEARTBEAT(1),

    /** Start a session with an access token. */
    IDENTIFY(2),

    /** Pick up a dropped session where it left off. */
    RESUME(6),

    /** The client should connect again and resume. */
    RECONNECT(7),

    /** The session cannot be resumed (or, when `d` is true, can be); identify again. */
    INVALID_SESSION(9),

    /** First frame on a new connection; carries the heartbeat interval. */
    HELLO(10),

    /** Answer to a heartbeat. */
    HEARTBEAT_ACK(11),
    ;

    companion object {
        /** The op with [code], or null when there is none. */
        fun of(code: Int): Op? = entries.firstOrNull { it.code == code }
    }
}
