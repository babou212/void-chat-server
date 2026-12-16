package org.voidchat.protocol.canary

import kotlinx.serialization.Serializable
import org.voidchat.protocol.Snowflake
import kotlin.time.Instant

/**
 * A ping posted through the canary service, as clients see it: in the reply to `POST /api/v1/canary/pings` and as the
 * `d` of the `CANARY_PING` event. [createdAt] is the time in [id].
 */
@Serializable
data class CanaryPingDto(
    val id: Snowflake,
    val userId: Snowflake,
    val text: String,
    val createdAt: Instant,
)
