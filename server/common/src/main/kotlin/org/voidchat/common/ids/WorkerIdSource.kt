package org.voidchat.common.ids

import arrow.core.Either
import kotlin.time.Duration

/** Why this process has no worker number to put into ids at the moment. */
sealed interface WorkerIdUnavailable {
    /** No number has been taken yet: the lease keeper has not started. */
    data object NotStarted : WorkerIdUnavailable

    /** Every number in the range is held by another process. */
    data object AllTaken : WorkerIdUnavailable

    /** Redis could not be reached to take a number. */
    data class Unreachable(
        val message: String,
    ) : WorkerIdUnavailable

    /** [workerId] was held, but a renewal failed or did not succeed within the lease time; another process may hold it now. */
    data class Lost(
        val workerId: Int,
    ) : WorkerIdUnavailable

    /** The lease keeper stopped and gave its number back. */
    data object Stopped : WorkerIdUnavailable

    /**
     * [workerId] was just taken, and another process may have held it until then and put its own clock's times into
     * ids. No id is made with it for [remaining], what is left of the takeover grace, so that a clock behind that
     * process's by less than the grace cannot repeat its times. Not an outage: [SnowflakeGenerator.next] waits it out.
     */
    data class TakingOver(
        val workerId: Int,
        val remaining: Duration,
    ) : WorkerIdUnavailable
}

/** Where a [SnowflakeGenerator] gets its worker number: a [WorkerIdLease] in services, a constant in tests. */
fun interface WorkerIdSource {
    fun workerId(): Either<WorkerIdUnavailable, Int>
}

/**
 * Thrown by [SnowflakeGenerator.next] when there is no worker number to issue ids with. An id made now could collide
 * with another process's, so this is an outage, not a domain outcome: the request fails, and the id generator
 * recovers once its lease keeper takes a number again. Never thrown for [WorkerIdUnavailable.TakingOver], which the
 * generator waits out.
 */
class WorkerIdUnavailableException(
    val reason: WorkerIdUnavailable,
) : IllegalStateException("No worker number to issue ids with: $reason")
