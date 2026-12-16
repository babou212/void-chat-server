package org.voidchat.common.outbox

import arrow.core.Either
import io.micrometer.core.instrument.Counter
import io.micrometer.core.instrument.Gauge
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Timer
import io.micrometer.core.instrument.composite.CompositeMeterRegistry
import io.micrometer.observation.Observation
import io.micrometer.observation.ObservationRegistry
import io.micrometer.observation.transport.Kind
import org.apache.kafka.clients.producer.RecordMetadata
import org.voidchat.common.observability.continuingTrace
import org.voidchat.common.observability.currentTraceParent
import org.voidchat.common.observability.observeSuspending
import java.time.Duration
import java.time.Instant
import java.util.concurrent.CompletableFuture

/**
 * Metrics and trace spans of the outbox relay:
 *
 * - `voidchat.outbox.published`: records published and deleted.
 * - `voidchat.outbox.failures`, tagged `reason`: batches Kafka did not take (`publish`), and leader connections
 *   lost or never made (`connection`).
 * - `voidchat.outbox.batch`: time to publish a batch and delete its rows.
 * - `voidchat.outbox.lag`: time from the start of the appending transaction to the record's deletion.
 * - `voidchat.outbox.backlog` and `voidchat.outbox.oldest.age` (seconds): the rows waiting in the outbox and how
 *   long the oldest has waited, as last sampled ([OutboxBacklogSampler]).
 * - an observation `voidchat.outbox.relay` around each batch, which becomes a span when tracing is on.
 * - an observation `voidchat.outbox.publish` around the send of each record appended in a trace, a producer span
 *   that continues that trace, and whose traceparent the record carries ([publishing]).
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
            observation.observeSuspending {
                relay().onLeft { failure ->
                    publishFailures.increment()
                    observation.error(failure.cause)
                }
            }
        } finally {
            sample.stop(batches)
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

    /**
     * Sends the record of a row appended in the trace [traceParent] names, in a `voidchat.outbox.publish` producer
     * span that continues that trace, from the send until Kafka's acknowledgement. [send] gets the traceparent the
     * record carries on: the span's own, or [traceParent] itself when tracing is off. A row appended outside any trace
     * is sent without a span or a traceparent.
     */
    fun publishing(
        traceParent: String?,
        send: (traceParent: String?) -> CompletableFuture<RecordMetadata>,
    ): CompletableFuture<RecordMetadata> =
        if (traceParent == null) {
            send(null)
        } else {
            val observation = Observation.createNotStarted(PUBLISH, { continuingTrace(traceParent, Kind.PRODUCER) }, observations).start()
            val sent = observation.openScope().use { send(currentTraceParent() ?: traceParent) }
            sent.whenComplete { _, failure ->
                failure?.let(observation::error)
                observation.stop()
            }
        }

    /**
     * Reports [backlog] as gauges, read whenever the registry asks: the rows waiting, and the seconds the oldest of them
     * has waited. Both read NaN while there is no sample.
     */
    fun watchBacklog(backlog: () -> OutboxBacklog?) {
        Gauge
            .builder(BACKLOG) { backlog()?.rows?.toDouble() ?: Double.NaN }
            .description("Rows waiting in the outbox, as last sampled")
            .register(meters)
        Gauge
            .builder(OLDEST_AGE) { backlog()?.oldestAge?.let { it.toNanos() / NANOS_PER_SECOND } ?: Double.NaN }
            .description("How long the oldest row in the outbox has waited, as last sampled")
            .baseUnit("seconds")
            .register(meters)
    }

    private fun failures(reason: String): Counter =
        Counter
            .builder("voidchat.outbox.failures")
            .description("Outbox relay failures")
            .tag("reason", reason)
            .register(meters)

    companion object {
        const val OBSERVATION = "voidchat.outbox.relay"
        const val PUBLISH = "voidchat.outbox.publish"
        const val BACKLOG = "voidchat.outbox.backlog"
        const val OLDEST_AGE = "voidchat.outbox.oldest.age"

        private const val NANOS_PER_SECOND = 1e9

        /** Telemetry that records nothing, for a context without a meter or observation registry. */
        fun noop(): OutboxTelemetry = OutboxTelemetry(CompositeMeterRegistry(), ObservationRegistry.NOOP)
    }
}
