package org.voidchat.common.ids

import arrow.core.Either
import arrow.core.left
import arrow.core.right
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.asCoroutineDispatcher
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.test.advanceTimeBy
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest
import org.junit.jupiter.api.Test
import org.voidchat.common.testing.SteppingClock
import org.voidchat.protocol.Snowflake
import java.time.Clock
import java.time.Instant
import java.time.ZoneId
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors
import java.util.concurrent.atomic.AtomicBoolean
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds

@OptIn(ExperimentalCoroutinesApi::class) // runCurrent, advanceTimeBy and the scheduler's virtual time
class SnowflakeGeneratorTest {
    private val worker = WorkerIdSource { 5.right() }
    private val start = Instant.parse("2026-12-15T00:00:00Z")

    @Test
    fun `three ids in one millisecond carry sequences 0, 1, 2 and the next millisecond starts again at 0`() =
        runTest {
            val clock = SteppingClock(start)
            val generator = SnowflakeGenerator(worker, clock)

            val sameMillisecond = List(3) { generator.next() }
            clock.advance(1.milliseconds)
            val ids = sameMillisecond + generator.next()

            assertEquals(listOf(0, 1, 2, 0), ids.map { Snowflake.sequenceOf(it) })
            assertEquals(
                listOf(0L, 0L, 0L, 1L).map { start.toEpochMilli() + it },
                ids.map { Snowflake.timestampOf(it).toEpochMilliseconds() },
            )
            assertEquals(setOf(5), ids.map { Snowflake.workerOf(it) }.toSet())
        }

    @Test
    fun `10,000 ids made on 4 threads are unique and increasing within each thread`() {
        val generator = SnowflakeGenerator(worker, Clock.systemUTC())
        val threads = List(4) { Executors.newSingleThreadExecutor() }

        val idsByThread =
            try {
                runBlocking {
                    threads
                        .map { thread -> async(thread.asCoroutineDispatcher()) { List(2_500) { generator.next() } } }
                        .awaitAll()
                }
            } finally {
                threads.forEach(ExecutorService::close)
            }

        assertEquals(10_000, idsByThread.flatten().toSet().size)
        assertTrue(idsByThread.all { ids -> ids.zipWithNext().all { (earlier, later) -> earlier.value < later.value } })
    }

    @Test
    fun `waits for the next millisecond when the sequence of this one is used up`() =
        runTest {
            val clock = SteppingClock(start)
            val generator = SnowflakeGenerator(worker, clock)
            val used = List(Snowflake.MAX_SEQUENCE + 1) { generator.next() }

            val waiting = async { generator.next() }
            runCurrent()
            assertFalse(waiting.isCompleted, "Issued more than ${Snowflake.MAX_SEQUENCE + 1} ids in one millisecond")
            clock.advance(1.milliseconds)
            val id = waiting.await()

            assertEquals(Snowflake.MAX_SEQUENCE, Snowflake.sequenceOf(used.last()))
            assertEquals(0, Snowflake.sequenceOf(id))
            assertEquals(start.toEpochMilli() + 1, Snowflake.timestampOf(id).toEpochMilliseconds())
        }

    @Test
    fun `waits out a clock that stepped back by up to 5 s`() =
        runTest {
            val clock = SteppingClock(start)
            val generator = SnowflakeGenerator(worker, clock)
            val before = generator.next()
            clock.advance((-5).seconds)

            val waiting = async { generator.next() }
            advanceTimeBy(4_999.milliseconds)
            assertFalse(waiting.isCompleted, "Issued an id while the clock was behind the last one")
            // Real time moves on while the generator waits.
            clock.advance(5.seconds)
            val after = waiting.await()

            assertEquals(5_000, testScheduler.currentTime)
            assertTrue(after.value > before.value)
            assertEquals(start.toEpochMilli(), Snowflake.timestampOf(after).toEpochMilliseconds())
        }

    @Test
    fun `fails when the clock stepped back by more than 5 s`() =
        runTest {
            val clock = SteppingClock(start)
            val generator = SnowflakeGenerator(worker, clock)
            generator.next()
            clock.advance(-(5.seconds + 1.milliseconds))

            val failure = assertFailsWith<SnowflakeClockException> { generator.next() }

            assertEquals(ClockError.SteppedBackTooFar(byMs = 5_001), failure.error)
        }

    @Test
    fun `throws when the lease is lost between reading the clock and issuing the id`() =
        runTest {
            val held = AtomicBoolean(true)
            val lease = WorkerIdSource { if (held.get()) 5.right() else WorkerIdUnavailable.Lost(5).left() }
            // The caller is paused right after reading the clock, for longer than the lease had left.
            val generator = SnowflakeGenerator(lease, PausingClock(SteppingClock(start)) { held.set(false) })

            val failure = assertFailsWith<WorkerIdUnavailableException> { generator.next() }

            assertEquals(WorkerIdUnavailable.Lost(5), failure.reason)
        }

    @Test
    fun `checks the lease again after waiting for the next millisecond`() =
        runTest {
            val held = AtomicBoolean(true)
            val clock = SteppingClock(start)
            val generator = SnowflakeGenerator({ if (held.get()) 5.right() else WorkerIdUnavailable.Lost(5).left() }, clock)
            List(Snowflake.MAX_SEQUENCE + 1) { generator.next() }

            val waiting = async { Either.catch { generator.next() } }
            runCurrent()
            held.set(false)
            clock.advance(1.milliseconds)

            assertEquals(WorkerIdUnavailable.Lost(5), (waiting.await().leftOrNull() as? WorkerIdUnavailableException)?.reason)
        }

    @Test
    fun `waits out the takeover grace of a worker number instead of throwing`() =
        runTest {
            val graceEndsMs = 2_000L
            val lease =
                WorkerIdSource {
                    val remainingMs = graceEndsMs - testScheduler.currentTime
                    if (remainingMs > 0) WorkerIdUnavailable.TakingOver(5, remainingMs.milliseconds).left() else 5.right()
                }
            val generator = SnowflakeGenerator(lease, SteppingClock(start))

            val waiting = async { generator.next() }
            advanceTimeBy(1_999.milliseconds)
            assertFalse(waiting.isCompleted, "Issued an id during the takeover grace")
            val id = waiting.await()

            assertEquals(graceEndsMs, testScheduler.currentTime)
            assertEquals(5, Snowflake.workerOf(id))
        }

    @Test
    fun `throws instead of issuing an id when there is no worker number`() =
        runTest {
            val generator = SnowflakeGenerator({ WorkerIdUnavailable.Lost(3).left() }, SteppingClock(start))

            val failure = assertFailsWith<WorkerIdUnavailableException> { generator.next() }

            assertEquals(WorkerIdUnavailable.Lost(3), failure.reason)
        }
}

/** [clock], running [afterRead] each time it has been read: what happens while its reader is paused right after. */
private class PausingClock(
    private val clock: Clock,
    private val afterRead: () -> Unit,
) : Clock() {
    override fun instant(): Instant = clock.instant().also { afterRead() }

    override fun getZone(): ZoneId = clock.zone

    override fun withZone(zone: ZoneId): Clock = PausingClock(clock.withZone(zone), afterRead)
}
