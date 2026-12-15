package org.voidchat.common.outbox

import arrow.core.right
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.common.serialization.ByteArraySerializer
import org.apache.kafka.common.serialization.StringSerializer
import org.voidchat.common.events.EventHeaders
import org.voidchat.common.events.Topics
import java.time.Instant
import java.util.UUID
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNotEquals
import kotlin.test.assertNull
import kotlin.test.assertTrue

class OutboxMappingTest {
    private val row =
        OutboxRow(
            id = 7,
            eventId = UUID.fromString("0193b2a4-5c1e-7d2f-8a3b-4c5d6e7f8091"),
            topic = Topics.CANARY_EVENTS,
            key = "channel-1".encodeToByteArray(),
            payload = byteArrayOf(1, 2, 3),
            createdAt = Instant.parse("2026-12-15T19:30:00.123456Z"),
        )

    @Test
    fun `a row becomes a record with its topic, key, payload and event headers`() {
        val record = row.toProducerRecord()

        assertEquals(Topics.CANARY_EVENTS, record.topic())
        assertContentEquals(row.key, record.key())
        assertContentEquals(row.payload, record.value())
        assertEquals(listOf(EventHeaders.EVENT_ID, EventHeaders.OCCURRED_AT), record.headers().map { it.key() })
        assertEquals(row.eventId.right(), EventHeaders.decodeEventId(record.headers().lastHeader(EventHeaders.EVENT_ID)?.value()))
        assertEquals(
            row.createdAt.right(),
            EventHeaders.decodeOccurredAt(record.headers().lastHeader(EventHeaders.OCCURRED_AT)?.value()),
        )
    }

    @Test
    fun `the partition comes from the key and the timestamp from the producer`() {
        val record = row.toProducerRecord()

        assertNull(record.partition())
        assertNull(record.timestamp())
    }

    @Test
    fun `a row without a key becomes a record without a key`() {
        val keyless = row.copy(key = null)

        assertNull(keyless.toProducerRecord().key())
    }

    @Test
    fun `rows with equal content are equal, though their key and payload are other arrays`() {
        val same = row.copy(key = row.key?.copyOf(), payload = row.payload.copyOf())

        assertEquals(row, same)
        assertEquals(row.hashCode(), same.hashCode())
        assertNotEquals(row, row.copy(payload = byteArrayOf(1, 2, 4)))
        assertNotEquals(row, row.copy(key = null))
    }

    @Test
    fun `draining goes on only after a full batch`() {
        assertTrue(moreMayBeWaiting(read = 500, batchSize = 500))
        assertFalse(moreMayBeWaiting(read = 499, batchSize = 500))
        assertFalse(moreMayBeWaiting(read = 0, batchSize = 500))
    }

    @Test
    fun `the relay's producer settings go over the service's and keep the rest`() {
        val config =
            relayProducerConfig(
                mapOf(
                    ProducerConfig.BOOTSTRAP_SERVERS_CONFIG to "kafka:9092",
                    ProducerConfig.ACKS_CONFIG to "1",
                    ProducerConfig.LINGER_MS_CONFIG to 20,
                    ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG to StringSerializer::class.java,
                    ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG to StringSerializer::class.java,
                ),
            )

        assertEquals(
            mapOf(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG to "kafka:9092",
                ProducerConfig.ACKS_CONFIG to "all",
                ProducerConfig.LINGER_MS_CONFIG to 0,
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG to ByteArraySerializer::class.java,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG to ByteArraySerializer::class.java,
                ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG to true,
            ),
            config,
        )
        assertFalse(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG in config)
    }
}
