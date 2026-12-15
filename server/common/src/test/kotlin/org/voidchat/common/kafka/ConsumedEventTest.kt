package org.voidchat.common.kafka

import arrow.core.left
import arrow.core.right
import kotlinx.coroutines.test.runTest
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.common.header.internals.RecordHeader
import org.apache.kafka.common.header.internals.RecordHeaders
import org.apache.kafka.common.record.TimestampType
import org.voidchat.common.events.EventHeaders
import org.voidchat.common.events.HeaderError
import org.voidchat.proto.canary.v1.CanaryEvent
import java.time.Instant
import java.util.Optional
import java.util.UUID
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertIs

class ConsumedEventTest {
    private val eventId = UUID.fromString("0193b2a4-5c1e-7d2f-8a3b-4c5d6e7f8091")
    private val occurredAt = Instant.parse("2026-12-15T19:30:00.123456Z")
    private val key = "channel-1".encodeToByteArray()

    @Test
    fun `a record with its headers and the topic's message decodes into an event`() {
        assertEquals(
            ConsumedEvent(eventId, occurredAt, key.copyOf(), ping(1), "canary.events", 2, 40).right(),
            decodeEvent(record(ping(1).toByteArray()), CanaryEvent.parser()),
        )
    }

    @Test
    fun `a missing or malformed header is a bad header`() {
        val withoutId = record(ping(1).toByteArray(), headers = headers() - EventHeaders.EVENT_ID)
        val badTime = record(ping(1).toByteArray(), headers = headers() + (EventHeaders.OCCURRED_AT to "yesterday"))

        assertEquals(
            DecodeFailure.BadHeader(HeaderError.Missing(EventHeaders.EVENT_ID)).left(),
            decodeEvent(withoutId, CanaryEvent.parser()),
        )
        assertEquals(
            DecodeFailure.BadHeader(HeaderError.Malformed(EventHeaders.OCCURRED_AT, "yesterday")).left(),
            decodeEvent(badTime, CanaryEvent.parser()),
        )
    }

    @Test
    fun `bytes that are not the topic's message are a bad value`() {
        val failure = decodeEvent(record("garbage".encodeToByteArray()), CanaryEvent.parser()).leftOrNull()

        assertIs<DecodeFailure.BadValue>(failure)
        assertEquals("undecodable", failure.kind)
    }

    @Test
    fun `a record without a value is a missing value`() {
        assertEquals(DecodeFailure.MissingValue.left(), decodeEvent(record(null), CanaryEvent.parser()))
    }

    @Test
    fun `each reason describes itself for the dead-letter headers`() {
        assertEquals(
            listOf(
                "Missing header event-id",
                "Malformed header occurred-at: 'yesterday'",
                "The record has no value",
                "Rejected: unknown guild",
            ),
            listOf(
                DecodeFailure.BadHeader(HeaderError.Missing(EventHeaders.EVENT_ID)),
                DecodeFailure.BadHeader(HeaderError.Malformed(EventHeaders.OCCURRED_AT, "yesterday")),
                DecodeFailure.MissingValue,
                Rejected("unknown guild"),
            ).map { it.description },
        )
    }

    @Test
    fun `a handler sees decoded events only, and its rejection is the outcome`() =
        runTest {
            val handled = mutableListOf<Long>()
            val handler =
                EventHandler(TOPIC, CanaryEvent.parser()) { event ->
                    handled += event.value.pinged.id
                    if (event.value.pinged.id == 2L) Rejected("two").left() else Unit.right()
                }

            val outcomes =
                listOf(record(ping(1).toByteArray()), record("garbage".encodeToByteArray()), record(ping(2).toByteArray()))
                    .map { handler.consume(it).leftOrNull()?.kind }

            assertEquals(listOf(null, "undecodable", "rejected"), outcomes)
            assertEquals(listOf(1L, 2L), handled)
        }

    private fun headers(): Map<String, String> =
        mapOf(EventHeaders.EVENT_ID to eventId.toString(), EventHeaders.OCCURRED_AT to occurredAt.toString())

    private fun record(
        value: ByteArray?,
        headers: Map<String, String> = headers(),
    ): EventRecord =
        ConsumerRecord<ByteArray?, ByteArray?>(
            TOPIC,
            2,
            40,
            0,
            TimestampType.CREATE_TIME,
            key.size,
            value?.size ?: -1,
            key,
            value,
            RecordHeaders(headers.map { (name, text) -> RecordHeader(name, text.encodeToByteArray()) }),
            Optional.empty(),
        )

    private companion object {
        const val TOPIC = "canary.events"
    }
}
