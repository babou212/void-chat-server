package org.voidchat.gateway.node

import arrow.core.Either
import arrow.core.getOrElse
import arrow.core.raise.either
import arrow.core.raise.ensure
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineName
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.ExecutorCoroutineDispatcher
import kotlinx.coroutines.Job
import kotlinx.coroutines.asCoroutineDispatcher
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeoutOrNull
import org.apache.kafka.clients.consumer.Consumer
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.serialization.ByteArrayDeserializer
import org.slf4j.LoggerFactory
import org.springframework.context.SmartLifecycle
import org.voidchat.common.events.Topics
import org.voidchat.common.observability.TRACE_PARENT_HEADER
import org.voidchat.common.redis.NodeRef
import org.voidchat.gateway.GatewayTelemetry
import java.util.concurrent.Executors
import java.util.concurrent.atomic.AtomicReference
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds
import kotlin.time.toJavaDuration

/** How the inbox reader stands, for the health endpoint and the slot lease. */
sealed interface ReaderStatus {
    /** It reads no partition: the node holds no slot. */
    data object Idle : ReaderStatus

    /** It reads the partition of [slot]. */
    data class Reading(
        val slot: NodeRef,
    ) : ReaderStatus

    /** Its consumer kept failing and was made anew, so records of [slot] were skipped. It reads nothing until assigned again. */
    data class Skipped(
        val slot: NodeRef,
    ) : ReaderStatus

    /** It has no consumer: making one failed for [reason], or the reader is stopped. */
    data class Down(
        val reason: String,
    ) : ReaderStatus
}

/** `gateway.inbox` has fewer [partitions] than the node has [slots]: some slots would have no partition to read. */
data class TooFewPartitions(
    val slots: Int,
    val partitions: Int,
)

/** Whether a node with [slots] slots can read a `gateway.inbox` of [partitions] partitions: every slot needs its own. */
fun inboxFits(
    slots: Int,
    partitions: Int,
): Either<TooFewPartitions, Unit> = either { ensure(slots <= partitions) { TooFewPartitions(slots, partitions) } }

/**
 * Reads the node's own partition of `gateway.inbox` and hands each record to [deliver].
 *
 * A plain Kafka consumer with no consumer group: the node's slot names its partition, so there is nothing to
 * balance and no offset to commit. It polls on a thread of its own. [assign] points it at a slot's partition from the
 * end and returns once that position is resolved, so whatever is written after the node accepts sessions is read.
 * A record that cannot be read is counted and skipped; without a group there is no dead-letter topic.
 *
 * A failed poll is logged, counted and tried again after [Settings.retryEvery]. Once [Settings.failedPolls] polls or
 * assignments in a row have failed, the consumer is closed and a new one made, which loses the position: records were
 * skipped, so [status] says [ReaderStatus.Skipped], and the slot lease, which checks [reading] every round, gives the
 * slot up, so every client reconnects, and claims another. [start] refuses to run when the topic has fewer partitions
 * than [Settings.slots], as [topicPartitions] tells.
 */
class InboxReader(
    private val consumerConfig: Map<String, Any>,
    private val deliver: suspend (InboxDelivery) -> Unit,
    private val telemetry: GatewayTelemetry,
    private val settings: Settings,
    private val topicPartitions: () -> Int,
    private val consumers: (Map<String, Any>) -> Consumer<ByteArray, ByteArray> = { config -> KafkaConsumer(config) },
) : SmartLifecycle {
    /**
     * The slots a node may claim, each of which needs its partition; how long [assign] may take and how long the
     * consumer may take to find a partition's end, both below the slot lease's time to live; how long to wait after a
     * failure; and how many failures in a row make the consumer be replaced.
     */
    data class Settings(
        val slots: Int,
        val assignTimeout: Duration,
        val positionTimeout: Duration,
        val retryEvery: Duration = 1.seconds,
        val failedPolls: Int = 3,
    ) {
        init {
            require(slots > 0) { "slots must be positive, was $slots" }
            require(positionTimeout.isPositive() && positionTimeout < assignTimeout) {
                "positionTimeout must be positive and below assignTimeout ($assignTimeout), was $positionTimeout"
            }
            require(retryEvery.isPositive()) { "retryEvery must be positive, was $retryEvery" }
            require(failedPolls > 0) { "failedPolls must be positive, was $failedPolls" }
        }
    }

    private val requests = Channel<Assignment>(Channel.UNLIMITED)
    private val status = AtomicReference<ReaderStatus>(ReaderStatus.Down(NOT_STARTED))
    private val running = AtomicReference<Running?>(null)

    /** How the reader stands now. */
    fun status(): ReaderStatus = status.get()

    /** Whether it reads a slot's partition and has skipped nothing since it was pointed there. */
    fun reading(): Boolean = status() is ReaderStatus.Reading

    /**
     * Reads the partition of [slot] from its end, or nothing when [slot] is null. Throws if Kafka cannot be reached, or
     * if the reader has not done it within [Settings.assignTimeout].
     */
    suspend fun assign(slot: NodeRef?) {
        val done = CompletableDeferred<Unit>()
        requests.send(Assignment(slot, done))
        checkNotNull(withTimeoutOrNull(settings.assignTimeout) { done.await() }) {
            "The inbox reader did not move to slot ${slot?.slot} within ${settings.assignTimeout}"
        }
    }

    override fun start() {
        inboxFits(settings.slots, topicPartitions()).getOrElse { tooFew ->
            error(
                "voidchat.gateway.inbox-partitions is ${tooFew.slots}, but ${Topics.GATEWAY_INBOX} has only ${tooFew.partitions} " +
                    "partitions: a node could claim a slot it cannot read",
            )
        }
        val dispatcher =
            Executors
                .newSingleThreadExecutor { task ->
                    Thread(task, THREAD_NAME).apply { isDaemon = true }
                }.asCoroutineDispatcher()
        val job = CoroutineScope(dispatcher + CoroutineName(THREAD_NAME)).launch { run(lost = null) }
        job.invokeOnCompletion { cause ->
            if (cause != null && cause !is CancellationException) log.error("The inbox reader stopped", cause)
            status.set(ReaderStatus.Down(STOPPED))
        }
        running.set(Running(job, dispatcher))
    }

    override fun stop() {
        running.getAndSet(null)?.let { (job, dispatcher) ->
            runBlocking { job.cancelAndJoin() }
            dispatcher.close()
            status.set(ReaderStatus.Down(STOPPED))
        }
    }

    override fun isRunning(): Boolean = running.get() != null

    /** After the node, which it feeds, and before the slot lease, which assigns it. */
    override fun getPhase(): Int = PHASE

    /** Reads with one consumer until it gives up on it, then with a new one; [lost] is the slot the last one read. */
    private tailrec suspend fun run(lost: NodeRef?) {
        val consumer = connect()
        status.set(lost?.let(ReaderStatus::Skipped) ?: ReaderStatus.Idle)
        val failed = consumer.use { read(it, assigned = null, failures = 0) }
        status.set(failed?.let(ReaderStatus::Skipped) ?: ReaderStatus.Idle)
        telemetry.consumerReplaced()
        log.error("Gave up on the inbox consumer after {} failures in a row; making a new one. Slot read: {}", settings.failedPolls, failed)
        run(failed)
    }

    /** A new consumer. While none can be made, the reader is down and tries again after [Settings.retryEvery]. */
    private tailrec suspend fun connect(): Consumer<ByteArray, ByteArray> {
        val made = Either.catch { consumers(inboxConsumerConfig(consumerConfig)) }
        return when (made) {
            is Either.Right -> {
                made.value
            }

            is Either.Left -> {
                log.error("Could not make the inbox consumer", made.value)
                status.set(ReaderStatus.Down(made.value.toString()))
                delay(settings.retryEvery)
                connect()
            }
        }
    }

    /**
     * Takes assignments and polls the assigned partition until [Settings.failedPolls] polls or assignments in a row
     * have failed; then returns the slot it was reading, if any.
     */
    private tailrec suspend fun read(
        consumer: Consumer<ByteArray, ByteArray>,
        assigned: NodeRef?,
        failures: Int,
    ): NodeRef? {
        currentCoroutineContext().ensureActive()
        // With nothing to read, wait for an assignment instead of polling nothing.
        val request = if (assigned == null) requests.receive() else requests.tryReceive().getOrNull()
        val moved = request?.let { reassign(consumer, newest(it)) }
        val current = if (moved == null) assigned else moved.getOrNull()
        val failed = if (moved?.isLeft() == true) failures + 1 else failures
        return when {
            failed >= settings.failedPolls -> {
                current
            }

            current == null -> {
                read(consumer, null, failed)
            }

            else -> {
                val polled = Either.catch { consumer.poll(POLL_TIMEOUT.toJavaDuration()) }
                when (polled) {
                    is Either.Right -> {
                        polled.value.forEach { record -> handle(record) }
                        read(consumer, current, 0)
                    }

                    is Either.Left -> {
                        telemetry.pollFailed()
                        log.warn(
                            "Could not poll {} partition {} ({} failures in a row)",
                            Topics.GATEWAY_INBOX,
                            current.slot,
                            failed + 1,
                            polled.value,
                        )
                        if (failed + 1 >= settings.failedPolls) {
                            current
                        } else {
                            delay(settings.retryEvery)
                            read(consumer, current, failed + 1)
                        }
                    }
                }
            }
        }
    }

    /** The newest of [first] and the assignments queued behind it; the older ones fail, since it replaces them. */
    private tailrec fun newest(first: Assignment): Assignment {
        val next = requests.tryReceive().getOrNull() ?: return first
        first.done.completeExceptionally(IllegalStateException("Replaced by a newer assignment"))
        return newest(next)
    }

    /** Points [consumer] at [request]'s slot from the end; the slot read from now on (null for none), or why not. */
    private fun reassign(
        consumer: Consumer<ByteArray, ByteArray>,
        request: Assignment,
    ): Either<Throwable, NodeRef?> =
        Either
            .catch {
                val partitions = listOfNotNull(request.slot?.let { TopicPartition(Topics.GATEWAY_INBOX, it.slot) })
                consumer.assign(partitions)
                consumer.seekToEnd(partitions)
                // Resolves the end offset now rather than at the next poll.
                partitions.forEach { partition -> consumer.position(partition, settings.positionTimeout.toJavaDuration()) }
                request.slot
            }.onLeft { failure ->
                log.warn("Could not read {} partition {} from its end", Topics.GATEWAY_INBOX, request.slot?.slot, failure)
                status.set(ReaderStatus.Idle)
                request.done.completeExceptionally(failure)
            }.onRight { slot ->
                slot?.let { log.info("Reading {} partition {} from its end", Topics.GATEWAY_INBOX, it.slot) }
                status.set(slot?.let(ReaderStatus::Reading) ?: ReaderStatus.Idle)
                request.done.complete(Unit)
            }

    private suspend fun handle(record: ConsumerRecord<ByteArray, ByteArray>) =
        inboxDeliveryOf(
            record.value(),
            record
                .headers()
                .lastHeader(TRACE_PARENT_HEADER)
                ?.value()
                ?.decodeToString(),
        ).fold(
            ifLeft = { error ->
                telemetry.unparseableRecord()
                log.warn("Skipped an inbox record that could not be read: {}", error)
            },
            ifRight = { delivery -> deliver(delivery) },
        )

    private data class Assignment(
        val slot: NodeRef?,
        val done: CompletableDeferred<Unit>,
    )

    private data class Running(
        val job: Job,
        val dispatcher: ExecutorCoroutineDispatcher,
    )

    companion object {
        /** Lifecycle phase: after the node, before the slot lease. */
        const val PHASE: Int = GatewayNode.PHASE + 1

        private const val THREAD_NAME = "gateway-inbox"
        private const val NOT_STARTED = "not started"
        private const val STOPPED = "stopped"
        private val POLL_TIMEOUT = 200.milliseconds
        private val log = LoggerFactory.getLogger(InboxReader::class.java)
    }
}

/**
 * The inbox consumer's settings over [base], Boot's consumer settings: no consumer group (a node reads its partition
 * by assignment, so nothing is committed), reading from the end when a position is lost, and bytes for keys and values.
 */
fun inboxConsumerConfig(base: Map<String, Any>): Map<String, Any> =
    base - ConsumerConfig.GROUP_ID_CONFIG - ConsumerConfig.GROUP_INSTANCE_ID_CONFIG +
        mapOf(
            ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG to false,
            ConsumerConfig.AUTO_OFFSET_RESET_CONFIG to "latest",
            ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG to ByteArrayDeserializer::class.java,
            ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG to ByteArrayDeserializer::class.java,
        )
