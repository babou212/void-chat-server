package org.voidchat.protocol.gateway

import kotlinx.serialization.Serializable
import org.voidchat.protocol.Snowflake

/** The `d` of HELLO: how often, in milliseconds, the client must send a heartbeat. */
@Serializable
data class HelloDto(
    val heartbeatInterval: Long,
)

/**
 * The `READY` event that answers IDENTIFY: the new session, the address of the node that holds it (RESUME goes
 * back there), and the user the token belongs to.
 */
@Serializable
data class ReadyDto(
    val sessionId: String,
    val resumeUrl: String,
    val userId: Snowflake,
)
