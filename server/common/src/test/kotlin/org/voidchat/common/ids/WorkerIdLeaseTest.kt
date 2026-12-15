package org.voidchat.common.ids

import arrow.core.left
import arrow.core.right
import io.lettuce.core.RedisClient
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import io.micrometer.observation.Observation
import io.micrometer.observation.ObservationHandler
import io.micrometer.observation.ObservationRegistry
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Test
import org.voidchat.common.redis.LeaseEvent
import org.voidchat.common.redis.LeaseTelemetry
import org.voidchat.common.redis.MicrometerLeaseTelemetry
import org.voidchat.common.redis.RedisLeases
import org.voidchat.common.redis.eventually
import org.voidchat.common.redis.withRedis
import org.voidchat.common.testing.TestInfra
import org.voidchat.common.testing.redisUrl
import org.voidchat.protocol.Snowflake
import java.time.Clock
import java.util.UUID
import java.util.concurrent.ConcurrentLinkedQueue
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertTrue
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.minutes
import kotlin.time.Duration.Companion.seconds
import kotlin.time.TestTimeSource
import kotlin.time.TimeSource

class WorkerIdLeaseTest {
    private val url = TestInfra.endpoints.redisUrl()

    /** Settings with a key prefix no other test uses, a few numbers to share, a short lease and a short takeover grace. */
    private fun settings(workers: IntRange): WorkerIdLease.Settings =
        WorkerIdLease.Settings(
            keyPrefix = "test:${UUID.randomUUID()}:snowflake:worker:",
            workers = workers,
            ttl = 1.seconds,
            renewEvery = 200.milliseconds,
            takeoverGrace = 100.milliseconds,
        )

    /** Records how each round of upkeep ended. */
    private class RecordingTelemetry : LeaseTelemetry {
        private val events = ConcurrentLinkedQueue<LeaseEvent>()

        override suspend fun <A> track(
            lease: String,
            eventOf: (A) -> LeaseEvent,
            attempt: suspend () -> A,
        ): A = attempt().also { events.add(eventOf(it)) }

        fun count(event: LeaseEvent): Int = events.count { it == event }
    }

    /** A process with an id generator whose worker lease has a Redis connection of its own. */
    private class Process(
        url: String,
        settings: WorkerIdLease.Settings,
        telemetry: LeaseTelemetry = LeaseTelemetry.NONE,
        timeSource: TimeSource.WithComparableMarks = TimeSource.Monotonic,
    ) : AutoCloseable {
        private val client = RedisClient.create(url)
        private val connection = client.connect()
        val lease = WorkerIdLease(RedisLeases(connection), settings, telemetry, timeSource = timeSource)
        val ids = SnowflakeGenerator(lease, Clock.systemUTC())

        /** Dies without giving its number back: the connection goes first, so the release on stop cannot reach Redis. */
        fun crash() {
            connection.close()
            lease.stop()
        }

        override fun close() {
            lease.stop()
            connection.close()
            client.close()
        }
    }

    @Test
    fun `two generators against one Redis hold different worker numbers, and a stopped one's number frees after the lease time`(): Unit =
        runBlocking {
            val settings = settings(workers = 0..1)
            Process(url, settings).use { first ->
                Process(url, settings).use { second ->
                    first.lease.start()
                    second.lease.start()
                    val firstWorker = Snowflake.workerOf(first.ids.next())
                    val secondWorker = Snowflake.workerOf(second.ids.next())

                    assertEquals(setOf(0, 1), setOf(firstWorker, secondWorker))

                    first.crash()
                    withRedis(url) { redis ->
                        assertEquals(1L, redis.sync().exists(workerKey(settings.keyPrefix, firstWorker)), "Freed before the lease ran out")
                    }
                    Process(url, settings).use { third ->
                        // Every number is held until the crashed one's lease runs out: start keeps trying until then.
                        third.lease.start()

                        assertEquals(firstWorker.right(), third.lease.workerId())
                        assertEquals(firstWorker, Snowflake.workerOf(third.ids.next()))
                        // The second kept its number past the lease time by renewing it.
                        assertEquals(secondWorker.right(), second.lease.workerId())
                    }
                }
            }
        }

    @Test
    fun `a stopped lease gives its number back at once`() {
        val settings = settings(workers = 0..0)
        Process(url, settings).use { first ->
            Process(url, settings).use { second ->
                first.lease.start()
                assertEquals(0.right(), first.lease.workerId())

                first.lease.stop()
                second.lease.start()

                assertEquals(WorkerIdUnavailable.Stopped.left(), first.lease.workerId())
                assertEquals(0.right(), second.lease.workerId())
            }
        }
    }

    @Test
    fun `a generator that has lost its lease throws instead of issuing an id`(): Unit =
        runBlocking {
            val settings = settings(workers = 0..0)
            Process(url, settings).use { process ->
                process.lease.start()
                process.ids.next()

                // Another process takes the number, as after a pause longer than the lease.
                withRedis(url) { redis -> redis.sync().set(workerKey(settings.keyPrefix, 0), "another process") }
                eventually { process.lease.workerId().leftOrNull() }

                assertFailsWith<WorkerIdUnavailableException> { process.ids.next() }
            }
        }

    @Test
    fun `a lease not renewed within its time counts as lost before any renewal fails`() {
        val time = TestTimeSource()
        // No takeover grace: this clock only moves when the test moves it.
        val settings = settings(workers = 0..1).copy(ttl = 1.minutes, renewEvery = 50.seconds, takeoverGrace = Duration.ZERO)
        Process(url, settings, timeSource = time).use { process ->
            process.lease.start()
            val worker = process.lease.workerId().getOrNull()
            assertNotNull(worker)

            time += 59.seconds
            assertEquals(worker.right(), process.lease.workerId())
            time += 1.seconds
            assertEquals(WorkerIdUnavailable.Lost(worker).left(), process.lease.workerId())
        }
    }

    @Test
    fun `ids wait out the takeover grace of a number just taken, and so does start`(): Unit =
        runBlocking {
            val grace = 1.seconds
            Process(url, settings(workers = 0..0).copy(takeoverGrace = grace)).use { process ->
                val startedAt = TimeSource.Monotonic.markNow()
                val starting =
                    async(Dispatchers.IO) {
                        process.lease.start()
                        startedAt.elapsedNow()
                    }
                val (seenAt, takingOver) =
                    eventually {
                        val now = TimeSource.Monotonic.markNow()
                        (process.lease.workerId().leftOrNull() as? WorkerIdUnavailable.TakingOver)?.let { now to it }
                    }

                val id = process.ids.next()

                assertTrue(seenAt.elapsedNow() >= takingOver.remaining, "Issued an id during the takeover grace")
                assertEquals(0, takingOver.workerId)
                assertEquals(0, Snowflake.workerOf(id))
                assertTrue(starting.await() >= grace, "start returned during the takeover grace")
                assertEquals(0.right(), process.lease.workerId())
            }
        }

    @Test
    fun `renewing the number held needs no grace, but a number taken after a loss waits it out`(): Unit =
        runBlocking {
            val telemetry = RecordingTelemetry()
            val settings = settings(workers = 0..1).copy(takeoverGrace = 1.seconds)
            Process(url, settings, telemetry).use { process ->
                process.lease.start()
                val worker = assertNotNull(process.lease.workerId().getOrNull())

                eventually { telemetry.count(LeaseEvent.RENEWED).takeIf { it >= 2 } }
                // A renewal that started the grace again would keep the number out of ids for a second after each round.
                assertEquals(worker.right(), process.lease.workerId())

                withRedis(url) { redis -> redis.sync().set(workerKey(settings.keyPrefix, worker), "another process") }
                val takingOver = eventually { process.lease.workerId().leftOrNull() as? WorkerIdUnavailable.TakingOver }

                assertEquals(1 - worker, takingOver.workerId)
            }
        }

    @Test
    fun `start keeps trying until the startup timeout, then fails startup`() {
        val settings = settings(workers = 0..0).copy(startupTimeout = 1_500.milliseconds)
        Process(url, settings).use { holder ->
            holder.lease.start()
            val telemetry = RecordingTelemetry()
            Process(url, settings, telemetry).use { process ->
                val failure = assertFailsWith<IllegalStateException> { process.lease.start() }

                assertEquals(
                    "Took no worker number ('${settings.keyPrefix}N') within 1.5s: every number in 0..0 is held by another process",
                    failure.message,
                )
                assertTrue(telemetry.count(LeaseEvent.UNAVAILABLE) >= 2, "Tried only once")
                assertFalse(process.lease.isRunning)
                assertEquals(WorkerIdUnavailable.AllTaken.left(), process.lease.workerId())
            }
        }
    }

    @Test
    fun `start waits for a number to free, then for its takeover grace`(): Unit =
        runBlocking {
            val settings = settings(workers = 0..0).copy(takeoverGrace = 500.milliseconds)
            Process(url, settings).use { holder ->
                holder.lease.start()
                Process(url, settings).use { process ->
                    val starting = async(Dispatchers.IO) { process.lease.start() }
                    eventually {
                        process.lease
                            .workerId()
                            .leftOrNull()
                            ?.takeIf { it == WorkerIdUnavailable.AllTaken }
                    }
                    assertFalse(starting.isCompleted, "start returned without a number")

                    val freed = TimeSource.Monotonic.markNow()
                    holder.lease.stop()
                    starting.await()

                    assertTrue(freed.elapsedNow() >= settings.takeoverGrace, "start returned during the takeover grace")
                    assertEquals(0.right(), process.lease.workerId())
                }
            }
        }

    @Test
    fun `reports every round of upkeep as a counted event in an observation`(): Unit =
        runBlocking {
            val meters = SimpleMeterRegistry()
            // Records what the observations reported, from the lease's own coroutine.
            val observed = ConcurrentLinkedQueue<Pair<String, String?>>()
            val observations =
                ObservationRegistry.create().apply {
                    observationConfig().observationHandler(
                        object : ObservationHandler<Observation.Context> {
                            override fun supportsContext(context: Observation.Context): Boolean = true

                            override fun onStop(context: Observation.Context) {
                                observed.add(
                                    context.name.orEmpty() to context.getLowCardinalityKeyValue(MicrometerLeaseTelemetry.EVENT_TAG)?.value,
                                )
                            }
                        },
                    )
                }
            val settings = settings(workers = 0..0)

            fun count(event: String): Double =
                meters
                    .find(MicrometerLeaseTelemetry.EVENTS)
                    .tags(MicrometerLeaseTelemetry.LEASE_TAG, WorkerIdLease.LEASE, MicrometerLeaseTelemetry.EVENT_TAG, event)
                    .counter()
                    ?.count() ?: 0.0

            Process(url, settings, MicrometerLeaseTelemetry(meters, observations)).use { process ->
                process.lease.start()
                eventually { count("renewed").takeIf { it >= 2 } }
                withRedis(url) { redis -> redis.sync().set(workerKey(settings.keyPrefix, 0), "another process") }
                eventually { count("unavailable").takeIf { it >= 1 } }
            }

            assertEquals(listOf(1.0, 1.0), listOf("acquired", "lost").map(::count))
            assertEquals(
                setOf("acquired", "renewed", "lost", "unavailable"),
                observed.filter { (name, _) -> name == MicrometerLeaseTelemetry.UPKEEP }.mapNotNull { it.second }.toSet(),
            )
            assertTrue(observed.all { (name, _) -> name == MicrometerLeaseTelemetry.UPKEEP })
        }
}
