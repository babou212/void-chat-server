package org.voidchat.protocol.gateway

/** The `t` of DISPATCH frames: the event names clients see. A ticket that adds an event adds its name here. */
object DispatchTypes {
    /** The answer to IDENTIFY, with a [ReadyDto]. */
    const val READY: String = "READY"

    /** The end of a RESUME replay. Its `d` is null. */
    const val RESUMED: String = "RESUMED"

    /** A ping posted through the canary service, with an [org.voidchat.protocol.canary.CanaryPingDto]. */
    const val CANARY_PING: String = "CANARY_PING"
}
