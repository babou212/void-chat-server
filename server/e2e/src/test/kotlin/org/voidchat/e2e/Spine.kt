package org.voidchat.e2e

import arrow.core.Either
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope
import org.voidchat.common.testing.Endpoints
import org.voidchat.common.testing.TestInfra
import org.voidchat.common.testing.TestIssuer
import org.voidchat.common.testing.redisUrl
import java.net.URI
import java.nio.file.Path

/**
 * The step-0 spine, each service in its own process: canary, fanout, and two gateway nodes, [gatewayA] and
 * [gatewayB]. All of them use the test infrastructure ([TestInfra]) and trust [TestIssuer.shared], so they run their
 * production security configuration. The nodes lease their slots for 3 s, renewed every second, so the lease of a
 * killed node runs out quickly.
 */
class Spine private constructor(
    val canary: ServiceProcess,
    val fanout: ServiceProcess,
    val gatewayA: ServiceProcess,
    val gatewayB: ServiceProcess,
) : AutoCloseable {
    val services: List<ServiceProcess> get() = listOf(canary, fanout, gatewayA, gatewayB)

    /** Stops every service gracefully, all at once, and waits for them. A node already killed is simply gone. */
    override fun close() {
        services.forEach(ServiceProcess::stop)
        services.forEach(ServiceProcess::close)
    }

    companion object {
        /**
         * Starts the spine, every service with [settings] on top of its own, and returns once every service reports
         * UP. canary declares canary.events, which fanout reads, so fanout starts once canary is up; the gateway nodes
         * start beside canary.
         */
        suspend fun start(settings: Map<String, String> = emptyMap()): Spine {
            // Every service trusts the shared issuer, and gets the caller's settings.
            val shared = TestIssuer.shared.properties() + settings
            val endpoints = TestInfra.endpoints
            val (canary, gatewayA, gatewayB) =
                startAll(
                    listOf(
                        ServiceSpec("canary", serviceJar("canary"), freePort(), TestInfra.properties(CANARY_DATABASE) + shared),
                        gatewaySpec("gateway-a", endpoints, shared),
                        gatewaySpec("gateway-b", endpoints, shared),
                    ),
                )
            val fanout =
                listOf(canary, gatewayA, gatewayB).closeOnFailure {
                    startAll(listOf(ServiceSpec("fanout", serviceJar("fanout"), freePort(), fanoutSettings(endpoints) + shared))).single()
                }
            return Spine(canary, fanout, gatewayA, gatewayB)
                .also { spine -> println("Spine started; service logs: ${spine.services.map(ServiceProcess::log)}") }
        }

        private fun gatewaySpec(
            name: String,
            endpoints: Endpoints,
            shared: Map<String, String>,
        ): ServiceSpec {
            val port = freePort()
            return ServiceSpec(name, serviceJar("gateway"), port, gatewaySettings(endpoints, port) + shared)
        }
    }
}

/** canary's database on the shared Postgres. */
const val CANARY_DATABASE = "canary"

/**
 * fanout's settings: Kafka, and the state Redis with a one-second command timeout, so a stuck call fails fast and the
 * record is tried again.
 */
fun fanoutSettings(endpoints: Endpoints): Map<String, String> =
    mapOf(
        "spring.kafka.bootstrap-servers" to endpoints.kafkaBootstrapServers,
        "voidchat.redis.state.url" to "${endpoints.redisUrl()}?timeout=1s",
    )

/**
 * The settings of the gateway node on [port]: Kafka, the state Redis, a slot lease of 3 s renewed every second, and
 * its own address, which READY gives clients as `resume_url`.
 */
fun gatewaySettings(
    endpoints: Endpoints,
    port: Int,
): Map<String, String> =
    mapOf(
        "spring.kafka.bootstrap-servers" to endpoints.kafkaBootstrapServers,
        "voidchat.redis.state.url" to endpoints.redisUrl(),
        "voidchat.gateway.lease-ttl" to "3s",
        "voidchat.gateway.lease-renew" to "1s",
        "voidchat.gateway.public-url" to gatewayUrl(port).toString(),
    )

/** The WebSocket address of the gateway node on [port]. */
fun gatewayUrl(port: Int): URI = URI("ws://localhost:$port/gateway")

/** The WebSocket address of this gateway node. */
val ServiceProcess.gatewayUrl: URI get() = gatewayUrl(port)

/** The boot jar of [service], which the test task passes as a system property (server/e2e/build.gradle.kts). */
fun serviceJar(service: String): Path {
    val property = "voidchat.e2e.$service-jar"
    return Path.of(requireNotNull(System.getProperty(property)) { "$property is set by the :server:e2e:test task" })
}

/**
 * Starts every service in [specs] at once and returns them in the same order. If any of them fails to start, the
 * others are stopped once they have started, and the first failure is thrown.
 */
suspend fun startAll(specs: List<ServiceSpec>): List<ServiceProcess> {
    val outcomes = coroutineScope { specs.map { spec -> async { Either.catch { ServiceProcess.start(spec) } } }.awaitAll() }
    val started = outcomes.mapNotNull { it.getOrNull() }
    outcomes.firstNotNullOfOrNull { it.leftOrNull() }?.let { failure ->
        started.forEach(ServiceProcess::close)
        throw failure
    }
    return started
}

/** Runs [block]; if it throws, stops these services before passing the failure on. */
inline fun <A> List<ServiceProcess>.closeOnFailure(block: () -> A): A =
    try {
        block()
    } catch (failure: Throwable) {
        forEach(ServiceProcess::close)
        throw failure
    }
