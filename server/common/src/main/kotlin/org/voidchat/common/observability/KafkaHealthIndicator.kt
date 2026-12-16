package org.voidchat.common.observability

import arrow.core.Either
import arrow.core.getOrElse
import org.apache.kafka.clients.admin.Admin
import org.apache.kafka.clients.admin.DescribeClusterOptions
import org.springframework.boot.health.contributor.Health
import org.springframework.boot.health.contributor.HealthIndicator
import java.time.Duration
import java.util.concurrent.TimeUnit

/**
 * Kafka's health, as the readiness probe's `kafka` member: UP when the cluster describes itself within [timeout],
 * DOWN otherwise, so a broker that hangs fails the probe instead of holding it. It asks with [admin], a client it
 * keeps for its whole life, so a check costs no new connection; closing the indicator closes it.
 */
class KafkaHealthIndicator(
    private val admin: Admin,
    private val timeout: Duration = DEFAULT_TIMEOUT,
) : HealthIndicator,
    AutoCloseable {
    override fun health(): Health {
        val cluster = admin.describeCluster(DescribeClusterOptions().timeoutMs(timeout.toMillis().toInt()))
        // The admin call gives up after the timeout; the wait has a margin, so the call's own error is the one seen.
        return Either
            .catch {
                val clusterId = cluster.clusterId().get(timeout.toMillis() + MARGIN_MS, TimeUnit.MILLISECONDS)
                val nodes = cluster.nodes().get(timeout.toMillis() + MARGIN_MS, TimeUnit.MILLISECONDS)
                Health
                    .up()
                    .withDetail("clusterId", clusterId)
                    .withDetail("nodes", nodes.size)
                    .build()
            }.getOrElse { Health.down(it).build() }
    }

    override fun close() = admin.close(CLOSE_TIMEOUT)

    companion object {
        /** How long a check waits for the cluster. */
        val DEFAULT_TIMEOUT: Duration = Duration.ofSeconds(2)

        private const val MARGIN_MS = 500L
        private val CLOSE_TIMEOUT: Duration = Duration.ofSeconds(5)
    }
}
