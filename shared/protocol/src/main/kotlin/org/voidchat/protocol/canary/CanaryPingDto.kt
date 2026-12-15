package org.voidchat.protocol.canary

import kotlinx.serialization.Serializable
import org.voidchat.protocol.Snowflake

/** A ping posted through the canary service, as clients see it in the `CANARY_PING` event. */
@Serializable
data class CanaryPingDto(
    val id: Snowflake,
    val userId: Snowflake,
    val text: String,
)
