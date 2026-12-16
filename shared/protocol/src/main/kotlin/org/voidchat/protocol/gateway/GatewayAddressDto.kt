package org.voidchat.protocol.gateway

import kotlinx.serialization.Serializable

/** The answer to `GET /api/v1/gateway`: the public address of the WebSocket gateway, where clients connect. */
@Serializable
data class GatewayAddressDto(
    val url: String,
)
