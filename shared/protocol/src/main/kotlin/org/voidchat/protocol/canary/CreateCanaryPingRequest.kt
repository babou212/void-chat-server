package org.voidchat.protocol.canary

import kotlinx.serialization.Serializable

/** The body of `POST /api/v1/canary/pings`. The canary service checks [text]; this type only carries it. */
@Serializable
data class CreateCanaryPingRequest(
    val text: String,
)
