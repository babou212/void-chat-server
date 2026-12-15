package org.voidchat.protocol.mappers

import org.voidchat.proto.canary.v1.Pinged
import org.voidchat.protocol.Snowflake
import org.voidchat.protocol.canary.CanaryPingDto

/** The client view of a canary ping, the `d` of a `CANARY_PING` event. */
fun Pinged.toDto(): CanaryPingDto =
    CanaryPingDto(
        id = Snowflake(id),
        userId = Snowflake(userId),
        text = text,
    )
