package org.voidchat.common.idempotency

import arrow.core.Either
import io.micrometer.core.instrument.Counter
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.composite.CompositeMeterRegistry
import io.micrometer.observation.Observation
import io.micrometer.observation.ObservationRegistry

/**
 * Metrics and trace spans of the processed-events table:
 *
 * - `voidchat.idempotency.duplicates`, tagged `consumer`: events not applied because they were before.
 * - `voidchat.idempotency.pruned`: rows the prune job deleted.
 * - `voidchat.idempotency.prune.failures`: prune runs that failed.
 * - an observation `voidchat.idempotency.prune` around each prune run, which becomes a timer and a span.
 */
class IdempotencyTelemetry(
    private val meters: MeterRegistry,
    private val observations: ObservationRegistry,
) {
    private val pruned =
        Counter
            .builder("voidchat.idempotency.pruned")
            .description("Processed-event rows deleted past their retention")
            .register(meters)

    private val pruneFailures =
        Counter
            .builder("voidchat.idempotency.prune.failures")
            .description("Prune runs of the processed-events table that failed")
            .register(meters)

    fun duplicate(consumer: String) =
        Counter
            .builder(DUPLICATES)
            .description("Events not applied again because they had been")
            .tag("consumer", consumer)
            .register(meters)
            .increment()

    /** Observes [prune], counting the rows it deleted, or the failure it threw. Cancellation is not caught. */
    suspend fun prune(prune: suspend () -> Long): Either<Throwable, Long> {
        val observation = Observation.createNotStarted(PRUNE_OBSERVATION, observations).contextualName("prune processed events").start()
        return try {
            Either
                .catch { prune() }
                .onRight { pruned.increment(it.toDouble()) }
                .onLeft { failure ->
                    pruneFailures.increment()
                    observation.error(failure)
                }
        } finally {
            observation.stop()
        }
    }

    companion object {
        const val DUPLICATES = "voidchat.idempotency.duplicates"
        const val PRUNE_OBSERVATION = "voidchat.idempotency.prune"

        /** Telemetry that records nothing, for a context without a meter or observation registry. */
        fun noop(): IdempotencyTelemetry = IdempotencyTelemetry(CompositeMeterRegistry(), ObservationRegistry.NOOP)
    }
}
