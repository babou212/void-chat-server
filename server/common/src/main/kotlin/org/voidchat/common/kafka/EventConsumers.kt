package org.voidchat.common.kafka

import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Tag
import io.micrometer.observation.ObservationRegistry
import kotlinx.coroutines.CoroutineName
import kotlinx.coroutines.runBlocking
import org.springframework.beans.factory.DisposableBean
import org.springframework.context.SmartLifecycle
import org.springframework.core.PropagationContextElement
import org.springframework.kafka.KafkaException
import org.springframework.kafka.core.DefaultKafkaConsumerFactory
import org.springframework.kafka.core.DefaultKafkaProducerFactory
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.kafka.core.MicrometerConsumerListener
import org.springframework.kafka.listener.AbstractMessageListenerContainer
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer
import org.springframework.kafka.listener.ConsumerRecordRecoverer
import org.springframework.kafka.listener.ContainerProperties
import org.springframework.kafka.listener.DefaultErrorHandler
import org.springframework.kafka.listener.MessageListener
import org.springframework.kafka.listener.MessageListenerContainer
import org.springframework.kafka.listener.RetryListener

/**
 * The listener containers of a service's [EventHandler]s, one per handler, all in consumer group [group]. They start
 * after every other bean and stop first.
 */
class EventConsumers(
    val group: String,
    private val containers: Map<String, ConcurrentMessageListenerContainer<ByteArray, ByteArray>>,
    private val deadLetterProducers: DefaultKafkaProducerFactory<ByteArray, ByteArray>,
) : SmartLifecycle,
    DisposableBean {
    /** The container of the handler for [topic], to stop and start it on its own. */
    fun container(topic: String): MessageListenerContainer? = containers[topic]

    override fun start() = containers.values.forEach { it.start() }

    override fun stop() = containers.values.forEach { it.stop() }

    override fun isRunning(): Boolean = containers.values.any { it.isRunning }

    override fun getPhase(): Int = AbstractMessageListenerContainer.DEFAULT_PHASE

    override fun destroy() = deadLetterProducers.destroy()
}

/**
 * Containers for [handlers] in consumer group [group]: consumers built from [consumerConfig], dead letters published
 * with a producer built from [producerConfig]. Kafka's client metrics go to [meters], and each delivery is observed
 * with [observations], when given.
 */
fun eventConsumers(
    handlers: List<EventHandler<*>>,
    group: String,
    consumerConfig: Map<String, Any>,
    producerConfig: Map<String, Any>,
    settings: ConsumerProperties,
    telemetry: ConsumerTelemetry,
    meters: MeterRegistry?,
    observations: ObservationRegistry?,
): EventConsumers {
    val producers = DefaultKafkaProducerFactory<ByteArray, ByteArray>(deadLetterProducerConfig(producerConfig))
    val template =
        KafkaTemplate(producers).apply {
            observations?.let { registry ->
                setObservationRegistry(registry)
                setObservationEnabled(true)
            }
        }
    val recoverer = deadLetterRecoverer(template, group)
    val consumers =
        DefaultKafkaConsumerFactory<ByteArray, ByteArray>(eventConsumerConfig(consumerConfig, group)).apply {
            // Binds each consumer's client metrics, records-lag among them, while it lives.
            meters?.let { addListener(MicrometerConsumerListener(it, listOf(Tag.of("consumer", group)))) }
        }
    val containers =
        handlers.associate { handler ->
            handler.topic to container(handler, group, consumers, recoverer, settings, telemetry, observations)
        }
    return EventConsumers(group, containers, producers)
}

private fun container(
    handler: EventHandler<*>,
    group: String,
    consumers: DefaultKafkaConsumerFactory<ByteArray, ByteArray>,
    recoverer: ConsumerRecordRecoverer,
    settings: ConsumerProperties,
    consumerTelemetry: ConsumerTelemetry,
    observations: ObservationRegistry?,
): ConcurrentMessageListenerContainer<ByteArray, ByteArray> {
    val telemetry = consumerTelemetry.topic(handler.topic)
    val properties =
        ContainerProperties(handler.topic).apply {
            // The offset is committed right after the listener returns, and only then.
            ackMode = ContainerProperties.AckMode.RECORD
            setClientId("$group-${handler.topic}")
            setMessageListener(handler.listener(recoverer, telemetry))
            observations?.let { registry ->
                setObservationRegistry(registry)
                setObservationEnabled(true)
            }
        }
    return ConcurrentMessageListenerContainer(consumers, properties).apply {
        concurrency = settings.concurrency
        commonErrorHandler = retryForever(settings.retry, telemetry)
        // Names the consumer threads.
        setBeanName("${handler.topic}.$group")
    }
}

/**
 * Runs the handler on the container's consumer thread, a thread of its own rather than an event loop, so a record
 * is done before the next one of its partition starts. A Left goes to the dead letters, which counts as done; an
 * exception goes to the container's error handler, which retries.
 *
 * The handler's coroutine carries the delivery's thread-local context (Spring's [PropagationContextElement]): the
 * container's observation, a span that continues the trace of the record's traceparent header, stays current on any
 * thread the handler resumes on, so an event it appends to the outbox carries that trace on.
 */
private fun EventHandler<*>.listener(
    recoverer: ConsumerRecordRecoverer,
    telemetry: TopicTelemetry,
): MessageListener<ByteArray, ByteArray> =
    MessageListener { record ->
        runBlocking(CoroutineName("consumer $topic") + PropagationContextElement()) { consume(record) }.fold(
            { reason ->
                recoverer.accept(record, reason.toException())
                telemetry.deadLettered(reason)
            },
            { telemetry.processed() },
        )
    }

/**
 * Retries a record whose handler threw: it seeks back to that record, so nothing after it on the partition is
 * handled first, and delivers it again after a backoff, without limit. Records the chassis gives up on never reach
 * it: they are dead-lettered by the listener. So no exception is classified as fatal, not even the ones Spring Kafka
 * treats so by default (ClassCastException and the conversion exceptions).
 */
private fun retryForever(
    retry: ConsumerProperties.Retry,
    telemetry: TopicTelemetry,
): DefaultErrorHandler =
    DefaultErrorHandler(retryBackOff(retry)).apply {
        setClassifications(emptyMap(), true)
        setRetryListeners(RetryListener { _, _, _ -> telemetry.retried() })
        setLogLevel(KafkaException.Level.WARN)
    }
