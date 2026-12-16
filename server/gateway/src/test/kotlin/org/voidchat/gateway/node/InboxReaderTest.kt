package org.voidchat.gateway.node

import arrow.core.left
import arrow.core.right
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import io.micrometer.observation.ObservationRegistry
import kotlinx.coroutines.runBlocking
import org.apache.kafka.clients.consumer.ConsumerRecords
import org.apache.kafka.clients.consumer.MockConsumer
import org.apache.kafka.common.KafkaException
import org.apache.kafka.common.TopicPartition
import org.junit.jupiter.api.Test
import org.springframework.boot.health.contributor.Status
import org.voidchat.common.events.Topics
import org.voidchat.common.redis.NodeRef
import org.voidchat.common.testing.eventually
import org.voidchat.gateway.GatewayTelemetry
import org.voidchat.gateway.inboxHealth
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds

/** The inbox reader on mock consumers: what it does when its consumer keeps failing, and what it refuses to start with. */
class InboxReaderTest {
    private val meters = SimpleMeterRegistry()
    private val telemetry = GatewayTelemetry(meters, ObservationRegistry.NOOP)
    private val settings =
        InboxReader.Settings(
            slots = 4,
            assignTimeout = 5.seconds,
            positionTimeout = 2.seconds,
            retryEvery = 10.milliseconds,
            failedPolls = 3,
        )
    private val slot = NodeRef(slot = 2, epoch = 7)

    /** A mock consumer that knows where the slot's partition ends, and whose empty polls take a moment, as real ones do. */
    private fun consumer(): MockConsumer<ByteArray, ByteArray> =
        object : MockConsumer<ByteArray, ByteArray>("latest") {
            override fun poll(timeout: java.time.Duration): ConsumerRecords<ByteArray, ByteArray> =
                super.poll(timeout).also { records -> if (records.isEmpty) Thread.sleep(EMPTY_POLL_MILLIS) }
        }.apply { updateEndOffsets(mapOf(TopicPartition(Topics.GATEWAY_INBOX, slot.slot) to 0L)) }

    private fun reader(
        consumers: List<MockConsumer<ByteArray, ByteArray>>,
        made: AtomicInteger,
        partitions: Int = settings.slots,
    ) = InboxReader(
        consumerConfig = emptyMap(),
        deliver = {},
        telemetry = telemetry,
        settings = settings,
        topicPartitions = { partitions },
        consumers = { consumers[made.getAndIncrement()] },
    )

    @Test
    fun `a consumer whose polls keep failing is replaced, and the reader says records were skipped until it is assigned again`() =
        runBlocking<Unit> {
            val broken = consumer()
            val fresh = consumer()
            repeat(settings.failedPolls) { broken.schedulePollTask { broken.setPollException(KafkaException("The broker is unwell")) } }
            val made = AtomicInteger()
            val reader = reader(listOf(broken, fresh), made)
            reader.start()
            try {
                reader.assign(slot)

                assertTrue(eventually(5.seconds) { reader.status() == ReaderStatus.Skipped(slot) }, "Status: ${reader.status()}")
                assertFalse(reader.reading(), "A reader that skipped records does not count as reading, so the lease gives the slot up")
                assertTrue(broken.closed())
                assertEquals(2, made.get(), "A new consumer was made")
                assertEquals(settings.failedPolls.toDouble(), meters.counter("voidchat.gateway.inbox.poll.failures").count())
                assertEquals(1.0, meters.counter("voidchat.gateway.inbox.consumers.replaced").count())

                reader.assign(null)
                assertEquals(ReaderStatus.Idle, reader.status())
                reader.assign(slot)
                assertEquals(ReaderStatus.Reading(slot), reader.status())
                assertTrue(reader.reading())
            } finally {
                reader.stop()
            }
            assertEquals(ReaderStatus.Down("stopped"), reader.status())
        }

    @Test
    fun `a reader refuses to start when the topic has fewer partitions than the node has slots`() {
        assertEquals(Unit.right(), inboxFits(slots = 4, partitions = 4))
        assertEquals(TooFewPartitions(slots = 5, partitions = 4).left(), inboxFits(slots = 5, partitions = 4))

        val reader = reader(listOf(consumer()), AtomicInteger(), partitions = settings.slots - 1)

        assertFailsWith<IllegalStateException> { reader.start() }
        assertFalse(reader.isRunning())
    }

    @Test
    fun `the reader is healthy only while it reads its slot`() {
        val reading = inboxHealth(ReaderStatus.Reading(slot))
        assertEquals(Status.UP, reading.status)
        assertEquals(2, reading.details["slot"])
        assertEquals(7L, reading.details["epoch"])

        listOf(ReaderStatus.Idle, ReaderStatus.Skipped(slot), ReaderStatus.Down("stopped")).forEach { status ->
            assertEquals(Status.DOWN, inboxHealth(status).status, "$status")
        }
    }

    private companion object {
        const val EMPTY_POLL_MILLIS = 20L
    }
}
