package org.voidchat.common.idempotency

import org.springframework.boot.context.properties.ConfigurationProperties
import java.time.Duration

/**
 * Settings of the processed-events table, under `voidchat.idempotency`.
 *
 * @property retention how long a processed event is remembered: the retention of the durable topics, past which
 * Kafka no longer holds the record to deliver it again.
 * @property pruneInterval how often each instance deletes what is past [retention]. Any instance may; the delete is
 * idempotent.
 * @property pruneBatchSize the most rows one delete statement removes.
 */
@ConfigurationProperties("voidchat.idempotency")
data class IdempotencyProperties(
    val retention: Duration = Duration.ofDays(7),
    val pruneInterval: Duration = Duration.ofHours(1),
    val pruneBatchSize: Int = 10_000,
) {
    init {
        require(retention.isPositive) { "voidchat.idempotency.retention must be positive, was $retention" }
        require(pruneInterval.isPositive) { "voidchat.idempotency.prune-interval must be positive, was $pruneInterval" }
        require(pruneBatchSize > 0) { "voidchat.idempotency.prune-batch-size must be positive, was $pruneBatchSize" }
    }
}
