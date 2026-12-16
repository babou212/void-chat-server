package org.voidchat.common.outbox

import org.springframework.boot.context.properties.ConfigurationProperties
import java.time.Duration

/**
 * Settings of the outbox relay, under `voidchat.outbox`.
 *
 * @property enabled whether this process runs a relay. Appending works either way.
 * @property batchSize the most rows the relay reads, publishes and deletes at a time.
 * @property pollInterval how often the leader looks at the table without being notified, and how often a relay
 * that is not the leader tries to become it.
 * @property queryTimeout how long the relay waits for its own database connection to connect or to answer a query
 * (the lock attempt, LISTEN, a read, a delete). One that takes longer counts as a lost connection: the relay closes
 * it, stops leading if it led, and campaigns again.
 * @property backlogInterval how often each instance samples the outbox's backlog for the `voidchat.outbox.backlog`
 * and `voidchat.outbox.oldest.age` gauges.
 */
@ConfigurationProperties("voidchat.outbox")
data class OutboxProperties(
    val enabled: Boolean = true,
    val batchSize: Int = 500,
    val pollInterval: Duration = Duration.ofSeconds(1),
    val queryTimeout: Duration = Duration.ofSeconds(10),
    val backlogInterval: Duration = Duration.ofSeconds(10),
) {
    init {
        require(batchSize > 0) { "voidchat.outbox.batch-size must be positive, was $batchSize" }
        require(pollInterval.isPositive) { "voidchat.outbox.poll-interval must be positive, was $pollInterval" }
        require(queryTimeout.isPositive) { "voidchat.outbox.query-timeout must be positive, was $queryTimeout" }
        require(backlogInterval.isPositive) { "voidchat.outbox.backlog-interval must be positive, was $backlogInterval" }
    }
}
