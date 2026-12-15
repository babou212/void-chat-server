package org.voidchat.common.ids

import arrow.core.Either
import arrow.core.getOrElse
import arrow.core.left
import arrow.core.raise.either
import arrow.core.raise.ensure
import arrow.core.raise.ensureNotNull
import arrow.core.recover
import kotlinx.coroutines.CoroutineName
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.asFlow
import kotlinx.coroutines.flow.firstOrNull
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeoutOrNull
import org.slf4j.LoggerFactory
import org.springframework.context.SmartLifecycle
import org.voidchat.common.redis.LeaseEvent
import org.voidchat.common.redis.LeaseTelemetry
import org.voidchat.common.redis.RedisLeases
import org.voidchat.protocol.Snowflake
import java.util.UUID
import java.util.concurrent.atomic.AtomicReference
import kotlin.random.Random
import kotlin.time.ComparableTimeMark
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds
import kotlin.time.TimeSource

/**
 * Holds one worker number on the state Redis, as the lease `snowflake:worker:{n}`, so no two processes put the same
 * number into ids.
 *
 * On [start] it tries the numbers of [Settings.workers] from a random one onwards, wrapping around, and keeps the
 * first it gets, trying again about every second until [Settings.startupTimeout]; it renews it every
 * [Settings.renewEvery] for [Settings.ttl], and gives it back on [stop]. A renewal that fails means the number is
 * lost; so does one that has not succeeded within the lease time, even before it fails, since another process may
 * hold the number by then. [workerId] then reports it and the generator stops issuing ids, and the same round tries
 * to take a number again. Every round is reported to [telemetry].
 *
 * A number just taken is held back for [Settings.takeoverGrace] before ids carry it ([WorkerIdUnavailable.TakingOver]);
 * a renewal of a number this process already holds is not.
 */
class WorkerIdLease(
    private val leases: RedisLeases,
    private val settings: Settings = Settings(),
    private val telemetry: LeaseTelemetry = LeaseTelemetry.NONE,
    private val random: Random = Random.Default,
    private val timeSource: TimeSource.WithComparableMarks = TimeSource.Monotonic,
    private val token: String = UUID.randomUUID().toString(),
) : WorkerIdSource,
    SmartLifecycle {
    /**
     * The lease's key prefix, the numbers it may take, its time to live, how often it is renewed, how long [start]
     * keeps trying to take a number before it fails startup, and the takeover grace.
     *
     * [takeoverGrace] is the clock skew we tolerate between hosts. A number is taken only once its lease has run out
     * or been given back, but the process that held it may have put its wall-clock time into ids until then. If this
     * host's clock is behind that process's, ids made at once could carry times it already used with the same
     * number, so ids wait this long after a number is taken.
     */
    data class Settings(
        val keyPrefix: String = KEY_PREFIX,
        val workers: IntRange = 0..Snowflake.MAX_WORKER,
        val ttl: Duration = 30.seconds,
        val renewEvery: Duration = 10.seconds,
        val startupTimeout: Duration = 30.seconds,
        val takeoverGrace: Duration = 2.seconds,
    ) {
        init {
            require(!workers.isEmpty() && workers.first >= 0 && workers.last <= Snowflake.MAX_WORKER) {
                "workers must be within 0..${Snowflake.MAX_WORKER}, was $workers"
            }
            require(renewEvery.isPositive() && renewEvery < ttl) { "renewEvery must be positive and below ttl ($ttl), was $renewEvery" }
            require(startupTimeout.isPositive()) { "startupTimeout must be positive, was $startupTimeout" }
            require(!takeoverGrace.isNegative()) { "takeoverGrace must not be negative, was $takeoverGrace" }
        }
    }

    /** A number this process holds: until [validUntil] unless renewed, and usable in ids from [usableFrom]. */
    private data class Held(
        val workerId: Int,
        val validUntil: ComparableTimeMark,
        val usableFrom: ComparableTimeMark,
    )

    private val state = AtomicReference<Either<WorkerIdUnavailable, Held>>(WorkerIdUnavailable.NotStarted.left())
    private val upkeep = AtomicReference<Job?>(null)

    override fun workerId(): Either<WorkerIdUnavailable, Int> =
        either {
            val held = state.get().bind()
            ensure(held.validUntil.hasNotPassedNow()) { WorkerIdUnavailable.Lost(held.workerId) }
            ensure(held.usableFrom.hasPassedNow()) { WorkerIdUnavailable.TakingOver(held.workerId, -held.usableFrom.elapsedNow()) }
            held.workerId
        }

    /**
     * Takes a number before returning, trying about every second for up to [Settings.startupTimeout], and waits out
     * its takeover grace, so ids can be issued once the application is up; then keeps it in the background. Fails
     * startup with an [IllegalStateException] when no number was taken in time: all are held, or Redis cannot be
     * reached.
     */
    override fun start() {
        runBlocking {
            withTimeoutOrNull(settings.startupTimeout) { takeFirst() }
                ?: error(startupFailure(settings, state.get().leftOrNull()))
            upkeep.set(CoroutineScope(Dispatchers.Default + CoroutineName("worker-id-lease")).launch { keepLeased() })
            awaitTakeover()
        }
    }

    /** Stops the upkeep and gives the number back. If Redis cannot be reached, the number frees itself after [Settings.ttl]. */
    override fun stop() {
        upkeep.getAndSet(null)?.let { job -> runBlocking { job.cancelAndJoin() } }
        state.getAndSet(WorkerIdUnavailable.Stopped.left()).onRight { held -> runBlocking { release(held) } }
    }

    override fun isRunning(): Boolean = upkeep.get() != null

    /** Early, so it starts before the web server and listeners that may need ids, and stops after them. */
    override fun getPhase(): Int = PHASE

    /** Tries to take a number about every second until one is taken. [workerId] reports how each attempt ended. */
    private tailrec suspend fun takeFirst(): Held {
        val attempt = acquire()
        state.set(attempt)
        return when (attempt) {
            is Either.Right -> {
                attempt.value
            }

            is Either.Left -> {
                delay(START_RETRY_EVERY)
                takeFirst()
            }
        }
    }

    /** Returns once ids may carry the number held: its takeover grace has passed. */
    private tailrec suspend fun awaitTakeover() {
        val reason = workerId().leftOrNull()
        if (reason is WorkerIdUnavailable.TakingOver) {
            delay(reason.remaining)
            awaitTakeover()
        }
    }

    private tailrec suspend fun keepLeased() {
        delay(settings.renewEvery)
        state.set(
            state.get().fold(
                ifLeft = { acquire() },
                // A number that is lost is replaced in the same round.
                ifRight = { held -> renew(held).recover { acquire().bind() } },
            ),
        )
        keepLeased()
    }

    private suspend fun acquire(): Either<WorkerIdUnavailable, Held> =
        telemetry.track(LEASE, { result -> result.event(LeaseEvent.ACQUIRED) }) {
            val mark = timeSource.markNow()
            either<WorkerIdUnavailable, Held> {
                val worker =
                    Either
                        .catch {
                            workerCandidates(settings.workers, start = settings.workers.random(random))
                                .asFlow()
                                .firstOrNull { worker -> leases.tryAcquire(workerKey(settings.keyPrefix, worker), token, settings.ttl) }
                        }.mapLeft { failure ->
                            log.warn("Could not reach Redis to take a worker number", failure)
                            WorkerIdUnavailable.Unreachable(failure.message ?: failure.javaClass.name)
                        }.bind()
                ensureNotNull(worker) { WorkerIdUnavailable.AllTaken }
                // The grace runs from after the number was taken: until then the process that held it may still use it.
                Held(worker, validUntil = mark + settings.ttl, usableFrom = timeSource.markNow() + settings.takeoverGrace)
            }.onRight { held -> log.info("Took worker number {}; ids carry it after {}", held.workerId, settings.takeoverGrace) }
                .onLeft { reason -> log.warn("No worker number to take: {}", reason) }
        }

    private suspend fun renew(held: Held): Either<WorkerIdUnavailable, Held> =
        telemetry.track(LEASE, { result -> result.event(LeaseEvent.RENEWED) }) {
            val mark = timeSource.markNow()
            either<WorkerIdUnavailable, Held> {
                val renewed =
                    Either
                        .catch { leases.renew(workerKey(settings.keyPrefix, held.workerId), token, settings.ttl) }
                        .onLeft { failure -> log.warn("Could not reach Redis to renew worker number {}", held.workerId, failure) }
                        .getOrElse { false }
                ensure(renewed) { WorkerIdUnavailable.Lost(held.workerId) }
                // Still ours: nobody else used it in between, so no grace.
                held.copy(validUntil = mark + settings.ttl)
            }.onLeft { log.warn("Lost worker number {}", held.workerId) }
        }

    private suspend fun release(held: Held) =
        telemetry.track(LEASE, { released: Boolean -> if (released) LeaseEvent.RELEASED else LeaseEvent.FAILED }) {
            Either
                .catch { withTimeoutOrNull(RELEASE_TIMEOUT) { leases.release(workerKey(settings.keyPrefix, held.workerId), token) } }
                .onLeft { failure -> log.warn("Could not give back worker number {}", held.workerId, failure) }
                .getOrNull() == true
        }

    companion object {
        /** The key prefix of the leases: `snowflake:worker:0` to `snowflake:worker:1023`. */
        const val KEY_PREFIX = "snowflake:worker:"

        /** The lease's name in metrics and spans. */
        const val LEASE = "snowflake-worker"

        const val PHASE = Int.MIN_VALUE / 2

        private val RELEASE_TIMEOUT = 5.seconds
        private val START_RETRY_EVERY = 1.seconds
        private val log = LoggerFactory.getLogger(WorkerIdLease::class.java)
    }
}

/** The lease key of worker number [worker]. */
fun workerKey(
    prefix: String,
    worker: Int,
): String = "$prefix$worker"

/** Each number of [workers] once, lazily: from [start] to the end of the range, then from its beginning up to [start]. */
fun workerCandidates(
    workers: IntRange,
    start: Int,
): Sequence<Int> {
    require(start in workers) { "start must be in $workers, was $start" }
    val size = workers.last - workers.first + 1
    return (0 until size).asSequence().map { offset -> workers.first + (start - workers.first + offset) % size }
}

/** Why [WorkerIdLease.start] failed, for the startup error: [last] is how the last attempt ended, null if none did. */
private fun startupFailure(
    settings: WorkerIdLease.Settings,
    last: WorkerIdUnavailable?,
): String {
    val why =
        when (last) {
            WorkerIdUnavailable.AllTaken -> "every number in ${settings.workers} is held by another process"
            is WorkerIdUnavailable.Unreachable -> "the state Redis cannot be reached (${last.message})"
            null, WorkerIdUnavailable.NotStarted -> "the state Redis did not answer"
            // Only a number held can be lost, stopped or taken over, and then start has succeeded.
            is WorkerIdUnavailable.Lost, is WorkerIdUnavailable.TakingOver, WorkerIdUnavailable.Stopped -> "$last"
        }
    return "Took no worker number ('${settings.keyPrefix}N') within ${settings.startupTimeout}: $why"
}

/** The [LeaseEvent] a round of upkeep ends with: [success] when it holds a number. */
private fun <A> Either<WorkerIdUnavailable, A>.event(success: LeaseEvent): LeaseEvent =
    fold(
        ifLeft = { reason ->
            when (reason) {
                is WorkerIdUnavailable.Lost -> LeaseEvent.LOST
                is WorkerIdUnavailable.Unreachable -> LeaseEvent.FAILED
                // NotStarted and Stopped are set by start and stop, and TakingOver only reported by workerId, never by a round.
                WorkerIdUnavailable.AllTaken,
                WorkerIdUnavailable.NotStarted,
                WorkerIdUnavailable.Stopped,
                is WorkerIdUnavailable.TakingOver,
                -> LeaseEvent.UNAVAILABLE
            }
        },
        ifRight = { success },
    )
