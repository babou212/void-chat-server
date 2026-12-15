package org.voidchat.common.ids

import arrow.core.left
import arrow.core.right
import org.junit.jupiter.api.Test
import org.voidchat.protocol.Snowflake
import kotlin.test.assertEquals

class NextSnowflakeTest {
    private val t0 = Snowflake.EPOCH_MS + 1_000_000
    private val worker = 7

    private fun idAt(
        ms: Long,
        sequence: Int,
    ): Snowflake = Snowflake.compose(ms - Snowflake.EPOCH_MS, worker, sequence)

    @Test
    fun `a new millisecond starts the sequence at 0`() {
        assertEquals((SnowflakeState(t0, 0) to idAt(t0, 0)).right(), nextSnowflake(SnowflakeState.INITIAL, t0, worker))
        assertEquals((SnowflakeState(t0 + 1, 0) to idAt(t0 + 1, 0)).right(), nextSnowflake(SnowflakeState(t0, 9), t0 + 1, worker))
    }

    @Test
    fun `ids within one millisecond count up the sequence`() {
        assertEquals((SnowflakeState(t0, 1) to idAt(t0, 1)).right(), nextSnowflake(SnowflakeState(t0, 0), t0, worker))
    }

    @Test
    fun `a used-up sequence waits for the next millisecond, which starts again at 0`() {
        val full = SnowflakeState(t0, Snowflake.MAX_SEQUENCE)

        assertEquals(ClockError.SequenceExhausted(untilMs = t0 + 1).left(), nextSnowflake(full, t0, worker))
        assertEquals((SnowflakeState(t0 + 1, 0) to idAt(t0 + 1, 0)).right(), nextSnowflake(full, t0 + 1, worker))
    }

    @Test
    fun `a clock that stepped back by up to 5 s is waited out`() {
        val state = SnowflakeState(t0, 3)

        assertEquals(ClockError.SteppedBack(byMs = 1, untilMs = t0).left(), nextSnowflake(state, t0 - 1, worker))
        assertEquals(ClockError.SteppedBack(byMs = 5_000, untilMs = t0).left(), nextSnowflake(state, t0 - 5_000, worker))
        // Back at the millisecond of the last id, the sequence carries on.
        assertEquals((SnowflakeState(t0, 4) to idAt(t0, 4)).right(), nextSnowflake(state, t0, worker))
    }

    @Test
    fun `a clock that stepped back by more than 5 s fails`() {
        assertEquals(ClockError.SteppedBackTooFar(byMs = 5_001).left(), nextSnowflake(SnowflakeState(t0, 3), t0 - 5_001, worker))
    }

    @Test
    fun `a clock outside the times an id can carry fails`() {
        val times = listOf(Snowflake.EPOCH_MS - 1, Snowflake.EPOCH_MS + Snowflake.MAX_SINCE_EPOCH_MS + 1)

        assertEquals(times.map { ClockError.OutOfRange(it).left() }, times.map { nextSnowflake(SnowflakeState.INITIAL, it, worker) })
    }

    @Test
    fun `the id carries the time, the worker and the sequence`() {
        val id = nextSnowflake(SnowflakeState(t0, 4), t0, worker).map { it.second }

        assertEquals(
            Triple(t0, worker, 5).right(),
            id.map { Triple(Snowflake.timestampOf(it).toEpochMilliseconds(), Snowflake.workerOf(it), Snowflake.sequenceOf(it)) },
        )
    }
}
