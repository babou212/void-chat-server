package org.voidchat.common.kafka

import io.micrometer.core.instrument.Counter
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.composite.CompositeMeterRegistry

/**
 * Record counts of the event consumers, tagged `topic`:
 *
 * - `voidchat.kafka.consumer.processed`: records whose handler returned Right.
 * - `voidchat.kafka.consumer.retried`: deliveries whose handler threw, each followed by another attempt.
 * - `voidchat.kafka.consumer.dead-lettered`, also tagged `reason` (`undecodable` or `rejected`): records sent
 *   to the dead-letter topic.
 *
 * Alongside them: Kafka's own consumer metrics (`kafka.consumer.*`, the lag among them) from Spring Kafka's
 * MicrometerConsumerListener, and Spring Kafka's `spring.kafka.listener` observation around every delivery, which
 * becomes a timer and a trace span.
 */
class ConsumerTelemetry(
    private val meters: MeterRegistry,
) {
    /** The counters of [topic]'s handler, registered now so that they read zero until something happens. */
    fun topic(topic: String): TopicTelemetry =
        TopicTelemetry(
            processed = counter(PROCESSED, "Records applied by their handler", topic),
            retried = counter(RETRIED, "Deliveries whose handler threw, to be attempted again", topic),
            undecodable = deadLettered(topic, DecodeFailure.KIND),
            rejected = deadLettered(topic, Rejected.KIND),
        )

    private fun counter(
        name: String,
        description: String,
        topic: String,
    ): Counter =
        Counter
            .builder(name)
            .description(description)
            .tag("topic", topic)
            .register(meters)

    private fun deadLettered(
        topic: String,
        kind: String,
    ): Counter =
        Counter
            .builder(DEAD_LETTERED)
            .description("Records sent to the dead-letter topic")
            .tag("topic", topic)
            .tag("reason", kind)
            .register(meters)

    companion object {
        const val PROCESSED = "voidchat.kafka.consumer.processed"
        const val RETRIED = "voidchat.kafka.consumer.retried"
        const val DEAD_LETTERED = "voidchat.kafka.consumer.dead-lettered"

        /** Telemetry that records nothing, for a context without a meter registry. */
        fun noop(): ConsumerTelemetry = ConsumerTelemetry(CompositeMeterRegistry())
    }
}

/** The counters of one topic's handler; see [ConsumerTelemetry]. */
class TopicTelemetry(
    private val processed: Counter,
    private val retried: Counter,
    private val undecodable: Counter,
    private val rejected: Counter,
) {
    fun processed() = processed.increment()

    fun retried() = retried.increment()

    fun deadLettered(reason: DeadLetterReason) =
        when (reason) {
            is DecodeFailure -> undecodable.increment()
            is Rejected -> rejected.increment()
        }
}
