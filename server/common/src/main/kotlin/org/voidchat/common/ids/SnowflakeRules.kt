package org.voidchat.common.ids

import arrow.core.Either
import arrow.core.raise.either
import arrow.core.raise.ensure
import org.voidchat.protocol.Snowflake
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds

/** How far back the clock may step and still be waited out rather than failing id generation. */
val MAX_CLOCK_STEP_BACK: Duration = 5.seconds

/** What a [SnowflakeGenerator] remembers between ids: the Unix millisecond of its last id and that id's sequence. */
data class SnowflakeState(
    val lastMs: Long,
    val sequence: Int,
) {
    companion object {
        /** Before the first id: every time an id can carry is later. */
        val INITIAL: SnowflakeState = SnowflakeState(lastMs = Long.MIN_VALUE, sequence = 0)
    }
}

/** Why no id can be made at the time the clock reads. */
sealed interface ClockError {
    /** Not now, but once the clock reads [untilMs]. */
    sealed interface Wait : ClockError {
        val untilMs: Long
    }

    /** All the sequence numbers of the current millisecond are used: try again in the next one, [untilMs]. */
    data class SequenceExhausted(
        override val untilMs: Long,
    ) : Wait

    /** The clock reads [byMs] milliseconds before the last id, within [MAX_CLOCK_STEP_BACK]: wait until it is back at [untilMs]. */
    data class SteppedBack(
        val byMs: Long,
        override val untilMs: Long,
    ) : Wait

    /** The clock reads [byMs] milliseconds before the last id, more than [MAX_CLOCK_STEP_BACK]: too long to wait. */
    data class SteppedBackTooFar(
        val byMs: Long,
    ) : ClockError

    /** [nowMs] is outside the times a [Snowflake] can carry. */
    data class OutOfRange(
        val nowMs: Long,
    ) : ClockError
}

/**
 * The id after [state] for [worker] when the clock reads [nowMs] (Unix milliseconds), with the state that follows it.
 * A new millisecond starts the sequence at 0; within the same millisecond the sequence counts up until it runs out;
 * a clock that stepped back is waited out up to [maxStepBack] and fails beyond.
 */
fun nextSnowflake(
    state: SnowflakeState,
    nowMs: Long,
    worker: Int,
    maxStepBack: Duration = MAX_CLOCK_STEP_BACK,
): Either<ClockError, Pair<SnowflakeState, Snowflake>> =
    either {
        val sinceEpochMs = nowMs - Snowflake.EPOCH_MS
        ensure(sinceEpochMs in 0..Snowflake.MAX_SINCE_EPOCH_MS) { ClockError.OutOfRange(nowMs) }
        val next =
            when {
                nowMs > state.lastMs -> {
                    SnowflakeState(lastMs = nowMs, sequence = 0)
                }

                nowMs == state.lastMs -> {
                    ensure(state.sequence < Snowflake.MAX_SEQUENCE) { ClockError.SequenceExhausted(untilMs = nowMs + 1) }
                    state.copy(sequence = state.sequence + 1)
                }

                else -> {
                    val byMs = state.lastMs - nowMs
                    ensure(byMs <= maxStepBack.inWholeMilliseconds) { ClockError.SteppedBackTooFar(byMs) }
                    raise(ClockError.SteppedBack(byMs, untilMs = state.lastMs))
                }
            }
        next to Snowflake.compose(sinceEpochMs, worker, next.sequence)
    }
