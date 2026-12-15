package org.voidchat.common.outbox

import arrow.core.Either
import arrow.core.getOrElse
import io.micrometer.core.instrument.Counter
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Timer
import io.micrometer.core.instrument.composite.CompositeMeterRegistry
import io.micrometer.observation.Observation
import io.micrometer.observation.ObservationRegistry
import java.time.Duration
import java.time.Instant

/**
 * Metrics and trace spans of the outbox relay:
 *
 * - `voidchat.outbox.published`: records published and deleted.
 * - `voidchat.outbox.failures`, tagged `reason`: batches Kafka did not take (`publish`), and leader connections
 *   lost or never made (`connection`).
 * - `voidchat.outbox.batch`: time to publish a batch and delete its rows.
 * - `voidchat.outbox.lag`: time from the start of the appending transaction to the record's deletion.
 * - an observation `voidchat.outbox.relay` around each batch, which becomes a span when tracing is on.
 */
class OutboxTelemetry(
    private val meters: MeterRegistry,
    private val observations: ObservationRegistry,
) {
    private val publishedRecords =
        Counter
            .builder("voidchat.outbox.published")
            .description("Outbox records published to Kafka and deleted")
            .register(meters)

    private val publishFailures = failures("publish")

    private val connectionFailures = failures("connection")

    private val batches =
        Timer
            .builder("voidchat.outbox.batch")
            .description("Time to publish a batch of outbox records and delete their rows")
            .register(meters)

    private val lag =
        Timer
            .builder("voidchat.outbox.lag")
            .description("Time from the start of the appending transaction to the record's deletion from the outbox")
            .register(meters)

    /** Times and observes [relay] of a batch of [size] rows, counting a failure if it returns one. */
    suspend fun <A> batch(
        size: Int,
        relay: suspend () -> Either<PublishFailed, A>,
    ): Either<PublishFailed, A> {
        val observation =
            Observation
                .createNotStarted(OBSERVATION, observations)
                .contextualName("outbox relay batch")
                .highCardinalityKeyValue("voidchat.outbox.batch.size", size.toString())
                .start()
        val sample = Timer.start(meters)
        return try {
            // Either.catch lets cancellation through, so a stopped relay is not reported as an error.
            Either
                .catch { relay() }
                .onLeft(observation::error)
                .getOrElse { failure -> throw failure }
                .onLeft { failure ->
                    publishFailures.increment()
                    observation.error(failure.cause)
                }
        } finally {
            sample.stop(batches)
            observation.stop()
        }
    }

    /** Counts the records appended at [appendedAt] that were published and deleted at [now]. */
    fun published(
        appendedAt: List<Instant>,
        now: Instant,
    ) {
        publishedRecords.increment(appendedAt.size.toDouble())
        appendedAt.forEach { lag.record(Duration.between(it, now)) }
    }

    fun connectionFailed() = connectionFailures.increment()

    private fun failures(reason: String): Counter =
        Counter
            .builder("voidchat.outbox.failures")
            .description("Outbox relay failures")
            .tag("reason", reason)
            .register(meters)

    companion object {
        const val OBSERVATION = "voidchat.outbox.relay"

        /** Telemetry that records nothing, for a context without a meter or observation registry. */
        fun noop(): OutboxTelemetry = OutboxTelemetry(CompositeMeterRegistry(), ObservationRegistry.NOOP)
    }
}
