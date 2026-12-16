package org.voidchat.gateway

import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.runApplication

/** The gateway service: WebSocket sessions, identify, heartbeat, resume and delivery from the node's inbox partition. */
@SpringBootApplication
class GatewayApplication

fun main(args: Array<String>) {
    runApplication<GatewayApplication>(*args)
}
