package org.voidchat.common.ids

import arrow.core.Either
import kotlinx.coroutines.delay
import org.voidchat.protocol.Snowflake
import java.time.Clock
import java.util.concurrent.atomic.AtomicReference

/**
 * Issues [Snowflake] ids for this process. Safe to call from any number of threads and coroutines; the ids each
 * caller gets are increasing.
 *
 * The rule is [nextSnowflake]. This class reads the state, the clock and then the worker number, and swaps the state
 * with a compare-and-set, so two callers never get the same sequence number. Waiting, when a millisecond's sequence
 * is used up, the clock stepped back by up to [MAX_CLOCK_STEP_BACK], or a worker number was just taken over
 * ([WorkerIdUnavailable.TakingOver]), suspends with [delay] and never blocks a thread; after a wait everything is
 * read again, the worker lease included.
 *
 * Not being able to issue an id is an outage rather than a domain outcome, so [next] throws instead of returning an
 * error: [WorkerIdUnavailableException] when the worker lease is lost (an id made then could collide with another
 * process's), and [SnowflakeClockException] when the clock is outside the id range or went back too far to wait out.
 */
class SnowflakeGenerator(
    private val workerIds: WorkerIdSource,
    private val clock: Clock,
) {
    private val state = AtomicReference(SnowflakeState.INITIAL)

    /** The next id. Throws [WorkerIdUnavailableException] or [SnowflakeClockException] as described on the class. */
    tailrec suspend fun next(): Snowflake {
        // State before clock: the clock is then read after whichever read made the state, so it is not behind it
        // unless it really stepped back. Clock before lease: the time an id carries was read while the lease was
        // still held, however long the caller is paused in between, so no id carries a time after the lease ended.
        // Between the lease check and the compare-and-set there is only the pure rule.
        val previous = state.get()
        val nowMs = clock.millis()
        return when (val lease = workerIds.workerId()) {
            is Either.Left -> {
                when (val reason = lease.value) {
                    is WorkerIdUnavailable.TakingOver -> {
                        delay(reason.remaining)
                        next()
                    }

                    else -> {
                        throw WorkerIdUnavailableException(reason)
                    }
                }
            }

            is Either.Right -> {
                when (val step = nextSnowflake(previous, nowMs, lease.value)) {
                    is Either.Right -> {
                        val (following, id) = step.value
                        // Losing the race to another caller means its id used this state: try again from the new one.
                        if (state.compareAndSet(previous, following)) id else next()
                    }

                    is Either.Left -> {
                        when (val error = step.value) {
                            is ClockError.Wait -> {
                                delay(error.untilMs - nowMs)
                                next()
                            }

                            is ClockError.SteppedBackTooFar, is ClockError.OutOfRange -> {
                                throw SnowflakeClockException(error)
                            }
                        }
                    }
                }
            }
        }
    }
}

/** Thrown by [SnowflakeGenerator.next] when the clock cannot give a time for an id; see [ClockError]. */
class SnowflakeClockException(
    val error: ClockError,
) : IllegalStateException("Cannot issue an id at this clock reading: $error")
