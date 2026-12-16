package org.voidchat.canary

import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.runApplication

/**
 * The canary service: `POST /api/v1/canary/pings` stores a ping and publishes it on `canary.events` through the
 * outbox. It proves the step-0 spine, and stays as the probe that measures send-to-deliver time.
 */
@SpringBootApplication
class CanaryApplication

fun main(args: Array<String>) {
    runApplication<CanaryApplication>(*args)
}
