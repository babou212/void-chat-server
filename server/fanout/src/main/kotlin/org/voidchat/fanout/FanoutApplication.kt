package org.voidchat.fanout

import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.runApplication

/**
 * fanout reads events, renders each to client JSON once, looks up the gateway nodes with a session in its audience,
 * and writes one record to each of those nodes' inbox partitions. It has no REST API (health and metrics only) and no
 * database.
 */
@SpringBootApplication
class FanoutApplication

fun main(args: Array<String>) {
    runApplication<FanoutApplication>(*args)
}
