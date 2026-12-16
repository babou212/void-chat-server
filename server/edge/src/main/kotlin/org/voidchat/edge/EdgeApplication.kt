package org.voidchat.edge

import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.runApplication

/**
 * edge, the public entry point: it routes each path to the service that owns it, turns away requests without a valid
 * token before they reach a service, and applies rate limits. It holds no business logic.
 */
@SpringBootApplication
class EdgeApplication

fun main(args: Array<String>) {
    runApplication<EdgeApplication>(*args)
}
