package org.voidchat.protocol.gateway

/** The WebSocket close codes the gateway ends a connection with, and what each means to the client. */
enum class CloseCode(
    val code: Int,
) {
    /** Something went wrong on the server; reconnect with backoff. */
    UNKNOWN_ERROR(4000),

    /** The client sent an op it may not send, or one that does not exist. */
    UNKNOWN_OPCODE(4001),

    /** The client sent a frame that could not be read. */
    DECODE_ERROR(4002),

    /** The client sent something other than IDENTIFY or RESUME first. */
    NOT_AUTHENTICATED(4003),

    /** The token in IDENTIFY or RESUME was not accepted. */
    AUTHENTICATION_FAILED(4004),

    /** The client sent IDENTIFY on a connection that already has a session. */
    ALREADY_AUTHENTICATED(4005),

    /** The client is sending too fast, or reading too slowly. */
    RATE_LIMITED(4008),

    /** No heartbeat arrived in time. */
    SESSION_TIMED_OUT(4009),
}
