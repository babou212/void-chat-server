package org.voidchat.protocol

import kotlinx.serialization.SerializationException
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.time.Instant

class SnowflakeTest {
    @Test
    fun `the timestamp and worker of a composed id read back`() {
        val id = Snowflake.compose(sinceEpochMs = 1000, worker = 5, sequence = 7)

        assertEquals(Instant.parse("2026-01-01T00:00:01Z"), Snowflake.timestampOf(id))
        assertEquals(5, Snowflake.workerOf(id))
        assertEquals(7, Snowflake.sequenceOf(id))
    }

    @Test
    fun `the epoch is 2026-01-01 UTC`() {
        assertEquals(Instant.parse("2026-01-01T00:00:00Z"), Instant.fromEpochMilliseconds(Snowflake.EPOCH_MS))
        assertEquals(Instant.parse("2026-01-01T00:00:00Z"), Snowflake.timestampOf(Snowflake.compose(0, 0, 0)))
    }

    @Test
    fun `the fields sit in 41 then 10 then 12 bits from the top`() {
        assertEquals(1L shl 22, Snowflake.compose(1, 0, 0).value)
        assertEquals(1L shl 12, Snowflake.compose(0, 1, 0).value)
        assertEquals(1L, Snowflake.compose(0, 0, 1).value)
        assertEquals(Long.MAX_VALUE, Snowflake.compose(Snowflake.MAX_SINCE_EPOCH_MS, Snowflake.MAX_WORKER, Snowflake.MAX_SEQUENCE).value)
    }

    @Test
    fun `the largest values of each field read back unchanged`() {
        val id = Snowflake.compose(Snowflake.MAX_SINCE_EPOCH_MS, Snowflake.MAX_WORKER, Snowflake.MAX_SEQUENCE)

        assertEquals(Instant.fromEpochMilliseconds(Snowflake.EPOCH_MS + Snowflake.MAX_SINCE_EPOCH_MS), Snowflake.timestampOf(id))
        assertEquals(1023, Snowflake.workerOf(id))
        assertEquals(4095, Snowflake.sequenceOf(id))
    }

    @Test
    fun `later ids sort after earlier ones`() {
        val ids = listOf(Snowflake.compose(5, 0, 0), Snowflake.compose(4, 1023, 4095), Snowflake.compose(5, 0, 1))

        assertEquals(listOf(ids[1], ids[0], ids[2]), ids.sortedBy { it.value })
    }

    @Test
    fun `an argument out of its range is refused`() {
        assertFailsWith<IllegalArgumentException> { Snowflake.compose(-1, 0, 0) }
        assertFailsWith<IllegalArgumentException> { Snowflake.compose(Snowflake.MAX_SINCE_EPOCH_MS + 1, 0, 0) }
        assertFailsWith<IllegalArgumentException> { Snowflake.compose(0, 1024, 0) }
        assertFailsWith<IllegalArgumentException> { Snowflake.compose(0, -1, 0) }
        assertFailsWith<IllegalArgumentException> { Snowflake.compose(0, 0, 4096) }
        assertFailsWith<IllegalArgumentException> { Snowflake.compose(0, 0, -1) }
    }

    @Test
    fun `in JSON an id is a decimal string`() {
        val id = Snowflake(Long.MAX_VALUE)

        assertEquals("\"9223372036854775807\"", ProtocolJson.encodeToString(Snowflake.serializer(), id))
        assertEquals(id, ProtocolJson.decodeFromString(Snowflake.serializer(), "\"9223372036854775807\""))
    }

    @Test
    fun `an id that is not a string of decimal digits does not parse`() {
        val invalid = listOf("\"abc\"", "\"\"", "\"-1\"", "\"+1\"", "\"1.5\"", "\"9223372036854775808\"", "42")

        invalid.forEach { json ->
            assertFailsWith<SerializationException>(json) { ProtocolJson.decodeFromString(Snowflake.serializer(), json) }
        }
    }
}
