package org.voidchat.gateway.node

import arrow.core.Either
import arrow.core.flatMap
import arrow.core.raise.either
import arrow.core.raise.ensure
import arrow.core.raise.ensureNotNull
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
import org.voidchat.common.ids.workerCandidates
import org.voidchat.common.redis.LeaseEvent
import org.voidchat.common.redis.LeaseTelemetry
import org.voidchat.common.redis.NodeRef
import org.voidchat.common.redis.RedisLeases
import org.voidchat.common.redis.RegistryKeys
import java.util.concurrent.atomic.AtomicReference
import kotlin.random.Random
import kotlin.time.ComparableTimeMark
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds
import kotlin.time.TimeSource

/** What a node does when it gains or loses its slot. */
interface SlotHolder {
    /** The node holds [slot]: point the inbox reader there, then accept sessions. Throws if that cannot be done. */
    suspend fun claimed(slot: NodeRef)

    /**
     * The slot is gone, or the lease is stopping: tell every socket to reconnect, drop the sessions, stop reading.
     * Harmless when the node holds no slot.
     */
    suspend fun lost()

    /** Whether the node still serves the slot it was given: false once its inbox reader skipped records or stopped. */
    fun serving(): Boolean
}

/** Why a claim round ended without a slot. */
sealed interface ClaimFailure {
    /** Every slot is leased by another node. */
    data object AllTaken : ClaimFailure

    /** Redis did not answer. */
    data object Unreachable : ClaimFailure

    /** A slot was taken but the node could not start reading it in time, so it was given back. */
    data class NotReady(
        val reason: String,
    ) : ClaimFailure
}

/** Why a renewal did not extend the lease. */
sealed interface RenewFailure {
    /** The key is gone or holds another epoch: the lease is lost. */
    data object Gone : RenewFailure

    /** Redis did not answer; the lease still counts until its time to live has passed. */
    data object NoAnswer : RenewFailure
}

/** Why a node gives its slot up, and whether the lease may still be its own to give back. */
private enum class Loss(
    val description: String,
    val giveBack: Boolean,
) {
    GONE("the lease is gone or held by another epoch", giveBack = false),
    EXPIRED("no renewal succeeded within its time to live", giveBack = true),
    NOT_SERVING("its inbox reader skipped records or stopped", giveBack = true),
}

/**
 * Holds one gateway inbox slot on the state Redis, as the lease `gw:slot:{n}` whose value is the claim's epoch.
 *
 * A claim takes a new epoch (`INCR gw:epoch`), then tries the slots of [Settings.slots] from a random one onwards,
 * wrapping around, with `SET gw:slot:n <epoch> NX PX ttl`, and hands the first it gets to [holder]. The holder must
 * take it within [Settings.announceTimeout] and before the lease runs out; if not, the node is wound down and the
 * slot given back. The lease is renewed [Settings.renewEvery] after the last claim or renewal that succeeded, each
 * attempt bounded by the time the lease has left on a monotonic clock. It is lost when a renewal finds it gone or held
 * by another epoch, when its time to live passes without a renewal, or when [holder] no longer serves it. Then
 * [holder] is told, the slot given back if it may still be held, and a new claim, with a new epoch, starts at once.
 * Every round is reported to [telemetry].
 *
 * [start] returns once a slot is held and the node accepts sessions there, so the web server, which starts after
 * it, never takes connections a node cannot serve; it fails startup after [Settings.startupTimeout]. [stop] winds
 * the node down as a loss does, whatever the lease was doing, then gives back the slot it had handed over; the lease
 * can be started again after it.
 */
class SlotLease(
    private val leases: RedisLeases,
    private val registry: GatewayRegistry,
    private val holder: SlotHolder,
    private val settings: Settings,
    private val telemetry: LeaseTelemetry = LeaseTelemetry.NONE,
    private val random: Random = Random.Default,
    private val timeSource: TimeSource.WithComparableMarks = TimeSource.Monotonic,
) : SmartLifecycle {
    /**
     * The number of slots, the lease's time to live and renewal interval, how long [start] may take, how long to wait
     * between claim rounds, and how long the holder may take to start serving a slot, which must be below the time to
     * live.
     */
    data class Settings(
        val slots: Int,
        val ttl: Duration,
        val renewEvery: Duration,
        val startupTimeout: Duration = 30.seconds,
        val retryEvery: Duration = 1.seconds,
        val announceTimeout: Duration = ttl - renewEvery,
    ) {
        init {
            require(slots > 0) { "slots must be positive, was $slots" }
            require(renewEvery.isPositive() && renewEvery < ttl) { "renewEvery must be positive and below ttl ($ttl), was $renewEvery" }
            require(startupTimeout.isPositive()) { "startupTimeout must be positive, was $startupTimeout" }
            require(retryEvery.isPositive()) { "retryEvery must be positive, was $retryEvery" }
            require(announceTimeout.isPositive() && announceTimeout < ttl) {
                "announceTimeout must be positive and below ttl ($ttl), was $announceTimeout"
            }
        }
    }

    /** The slot held: claimed or last renewed at [since], valid for the time to live from then, next renewed at [due]. */
    private data class Held(
        val node: NodeRef,
        val since: ComparableTimeMark,
        val due: ComparableTimeMark,
    )

    /** The slot handed to [holder] and not given back yet, for [stop]; set in the step that hands it over. */
    private val handedOver = AtomicReference<NodeRef?>(null)
    private val upkeep = AtomicReference<Job?>(null)

    override fun start() {
        runBlocking {
            val first =
                withTimeoutOrNull(settings.startupTimeout) { claimUntilHeld() } ?: run {
                    giveUp()
                    error("Held no gateway slot within ${settings.startupTimeout}: all are leased, or Redis or Kafka cannot be reached")
                }
            upkeep.set(CoroutineScope(Dispatchers.Default + CoroutineName("gateway-slot-lease")).launch { keep(first) })
        }
    }

    override fun stop() {
        upkeep.getAndSet(null)?.let { job -> runBlocking { job.cancelAndJoin() } }
        runBlocking { giveUp() }
    }

    override fun isRunning(): Boolean = upkeep.get() != null

    /** After the node and the inbox reader, which it drives, and before the web server. */
    override fun getPhase(): Int = PHASE

    private tailrec suspend fun keep(current: Held) {
        // A mark in the future: minus its elapsed time is the time left until it.
        delay(-current.due.elapsedNow())
        keep(round(current))
    }

    /** One round of upkeep: the slot held after it. */
    private suspend fun round(current: Held): Held =
        if (!holder.serving()) {
            reclaim(current, Loss.NOT_SERVING)
        } else {
            renew(current).fold(
                ifLeft = { failure ->
                    when {
                        failure == RenewFailure.Gone -> reclaim(current, Loss.GONE)
                        current.validUntil().hasPassedNow() -> reclaim(current, Loss.EXPIRED)
                        else -> current.copy(due = minOf(timeSource.markNow() + settings.renewEvery, current.validUntil()))
                    }
                },
                ifRight = { renewed -> renewed },
            )
        }

    /** The slot is lost: the node is wound down and a new slot claimed, after the old one is given back if it may still be held. */
    private suspend fun reclaim(
        lost: Held,
        loss: Loss,
    ): Held {
        log.warn("Lost gateway slot {} of epoch {}: {}", lost.node.slot, lost.node.epoch, loss.description)
        windDown()
        if (loss.giveBack) release(lost.node)
        handedOver.compareAndSet(lost.node, null)
        return claimUntilHeld()
    }

    /** Winds the node down, whatever it holds, then gives back the slot it was handed, if any. */
    private suspend fun giveUp() {
        windDown()
        handedOver.getAndSet(null)?.let { node -> release(node) }
    }

    /**
     * Tells [holder] the slot is gone, and waits at most the lease's time to live for it. The node queues the loss at
     * once and never drops it, so one that takes longer still winds down, before any slot it is given next.
     */
    private suspend fun windDown() {
        Either
            .catch { withTimeoutOrNull(settings.ttl) { holder.lost() } }
            .onLeft { failure -> log.error("Could not wind the gateway node down", failure) }
            .onRight { done -> if (done == null) log.warn("The gateway node did not wind down within {}", settings.ttl) }
    }

    private tailrec suspend fun claimUntilHeld(): Held {
        val claimed = claim().flatMap { candidate -> announce(candidate) }
        return when (claimed) {
            is Either.Right -> {
                claimed.value
            }

            is Either.Left -> {
                delay(settings.retryEvery)
                claimUntilHeld()
            }
        }
    }

    private suspend fun claim(): Either<ClaimFailure, Held> =
        telemetry.track(LEASE, { result: Either<ClaimFailure, Held> -> result.claimEvent() }) {
            either {
                val mark = timeSource.markNow()
                val epoch =
                    registry
                        .nextEpoch()
                        .mapLeft { unavailable ->
                            log.warn("Could not take an epoch to claim a gateway slot: {}", unavailable)
                            ClaimFailure.Unreachable
                        }.bind()
                val token = epoch.toString()
                val slot =
                    Either
                        .catch {
                            workerCandidates(0 until settings.slots, start = random.nextInt(settings.slots))
                                .asFlow()
                                .firstOrNull { slot -> acquire(slot, token) }
                        }.mapLeft { failure ->
                            log.warn("Could not reach Redis to claim a gateway slot", failure)
                            ClaimFailure.Unreachable
                        }.bind()
                ensureNotNull(slot) { ClaimFailure.AllTaken }
                Held(NodeRef(slot, epoch), since = mark, due = mark + settings.renewEvery)
            }.onRight { candidate -> log.info("Claimed gateway slot {} with epoch {}", candidate.node.slot, candidate.node.epoch) }
                .onLeft { failure -> log.warn("Claimed no gateway slot: {}", failure) }
        }

    // A slot whose SET did not answer in time counts as taken; if it was in fact set, it expires unrenewed.
    private suspend fun acquire(
        slot: Int,
        token: String,
    ): Boolean = withTimeoutOrNull(settings.renewEvery) { leases.tryAcquire(RegistryKeys.gatewaySlot(slot), token, settings.ttl) } == true

    /**
     * Hands a fresh claim to [holder], noting it for [stop] in the same step. If [holder] fails, does not finish within
     * [Settings.announceTimeout], or finishes after the lease ran out, the node is wound down and the slot given back.
     */
    private suspend fun announce(candidate: Held): Either<ClaimFailure, Held> {
        handedOver.set(candidate.node)
        return either {
            val announced =
                Either
                    .catch { withTimeoutOrNull(settings.announceTimeout) { holder.claimed(candidate.node) } }
                    .mapLeft { failure ->
                        log.warn("Could not start reading gateway slot {}", candidate.node.slot, failure)
                        ClaimFailure.NotReady(failure.javaClass.simpleName)
                    }.bind()
            ensureNotNull(announced) { ClaimFailure.NotReady("not ready within ${settings.announceTimeout}") }
            ensure(!candidate.validUntil().hasPassedNow()) { ClaimFailure.NotReady("the lease ran out first") }
            candidate
        }.onLeft { failure ->
            log.warn("Giving gateway slot {} back: {}", candidate.node.slot, failure)
            windDown()
            release(candidate.node)
            handedOver.compareAndSet(candidate.node, null)
        }
    }

    /** Extends the lease, or says why not. The attempt is bounded by the time the lease has left. */
    private suspend fun renew(current: Held): Either<RenewFailure, Held> =
        telemetry.track(LEASE, { result: Either<RenewFailure, Held> -> result.renewEvent() }) {
            either {
                val mark = timeSource.markNow()
                val timeout = minOf(settings.renewEvery, -current.validUntil().elapsedNow())
                val renewed =
                    Either
                        .catch {
                            withTimeoutOrNull(timeout) {
                                leases.renew(RegistryKeys.gatewaySlot(current.node.slot), current.node.epoch.toString(), settings.ttl)
                            }
                        }.onLeft { failure -> log.warn("Could not reach Redis to renew gateway slot {}", current.node.slot, failure) }
                        .getOrNull()
                ensureNotNull(renewed) { RenewFailure.NoAnswer }
                ensure(renewed) { RenewFailure.Gone }
                Held(current.node, since = mark, due = mark + settings.renewEvery)
            }
        }

    private suspend fun release(node: NodeRef) =
        telemetry.track(LEASE, { released: Boolean -> if (released) LeaseEvent.RELEASED else LeaseEvent.FAILED }) {
            Either
                .catch {
                    withTimeoutOrNull(settings.renewEvery) {
                        leases.release(RegistryKeys.gatewaySlot(node.slot), node.epoch.toString())
                    }
                }.onLeft { failure -> log.warn("Could not give back gateway slot {}", node.slot, failure) }
                .getOrNull() == true
        }

    /** When the lease runs out unless renewed. */
    private fun Held.validUntil(): ComparableTimeMark = since + settings.ttl

    companion object {
        /** The lease's name in metrics and spans. */
        const val LEASE = "gateway-slot"

        /** Lifecycle phase: after the node and its inbox reader, well before the web server. */
        const val PHASE: Int = GatewayNode.PHASE + 2

        private val log = LoggerFactory.getLogger(SlotLease::class.java)
    }
}

private fun Either<ClaimFailure, *>.claimEvent(): LeaseEvent =
    fold(
        ifLeft = { failure ->
            when (failure) {
                ClaimFailure.AllTaken -> LeaseEvent.UNAVAILABLE
                ClaimFailure.Unreachable, is ClaimFailure.NotReady -> LeaseEvent.FAILED
            }
        },
        ifRight = { LeaseEvent.ACQUIRED },
    )

private fun Either<RenewFailure, *>.renewEvent(): LeaseEvent =
    fold(
        ifLeft = { failure ->
            when (failure) {
                RenewFailure.Gone -> LeaseEvent.LOST
                RenewFailure.NoAnswer -> LeaseEvent.FAILED
            }
        },
        ifRight = { LeaseEvent.RENEWED },
    )
