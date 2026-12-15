package org.voidchat.common.idempotency

import arrow.core.Either
import arrow.core.raise.Raise
import arrow.core.raise.either
import arrow.core.right
import org.springframework.r2dbc.core.DatabaseClient
import org.springframework.r2dbc.core.awaitRowsUpdated
import org.springframework.transaction.reactive.TransactionalOperator
import org.springframework.transaction.reactive.executeAndAwait
import java.time.Duration
import java.time.Instant
import java.util.UUID

/**
 * The events [consumer] has applied, in the `processed_events` table, so that an event delivered again is applied
 * once. Rows are pruned after a retention period ([ProcessedEventsPruner]).
 */
class ProcessedEvents(
    private val db: DatabaseClient,
    private val transactions: TransactionalOperator,
    val consumer: String,
    private val telemetry: IdempotencyTelemetry,
) {
    /**
     * Runs [block] unless the event [eventId] was processed before, in one transaction with the record that it now
     * is, so the two commit together or not at all:
     *
     * - first time: [block] runs, and the result is Right when it returns, after the commit.
     * - again: [block] does not run; the result is Right.
     * - [block] raises: both are rolled back and the result is that Left. The event is not marked processed, so a
     *   later delivery, say from the dead-letter topic once the cause is fixed, is applied.
     * - [block] throws: both are rolled back and the exception propagates.
     *
     * Database work in [block] joins the transaction when it goes through the same connection factory. Inside an
     * [org.voidchat.common.kafka.EventHandler], `processed.once(event.eventId) { ... }` as the handler's result infers
     * the error type; elsewhere give it, as in `once<Nothing>(id) { ... }`.
     */
    suspend fun <E> once(
        eventId: UUID,
        block: suspend Raise<E>.() -> Unit,
    ): Either<E, Unit> =
        transactions.executeAndAwait { transaction ->
            if (db.recordProcessed(consumer, eventId)) {
                either { block() }.onLeft { transaction.setRollbackOnly() }
            } else {
                telemetry.duplicate(consumer)
                Unit.right()
            }
        }
}

/** Records that [consumer] processed [eventId]; false when it had been recorded before. */
suspend fun DatabaseClient.recordProcessed(
    consumer: String,
    eventId: UUID,
): Boolean =
    sql(RECORD)
        .bind("consumer", consumer)
        .bind("eventId", eventId)
        .fetch()
        .awaitRowsUpdated() == 1L

/**
 * Deletes the processed events recorded before [cutoff], [batchSize] rows per statement so that no statement holds
 * many locks for long, and returns how many there were.
 */
tailrec suspend fun DatabaseClient.pruneProcessedEvents(
    cutoff: Instant,
    batchSize: Int,
    deletedSoFar: Long = 0,
): Long {
    val deleted =
        sql(PRUNE)
            .bind("cutoff", cutoff)
            .bind("limit", batchSize)
            .fetch()
            .awaitRowsUpdated()
    return if (deleted < batchSize) deletedSoFar + deleted else pruneProcessedEvents(cutoff, batchSize, deletedSoFar + deleted)
}

/** Rows recorded before this, at [now], are past [retention]. */
fun pruneCutoff(
    now: Instant,
    retention: Duration,
): Instant = now - retention

// The primary key makes a second insert of the same pair a no-op, also when two transactions race: the later one
// waits for the earlier to commit, then inserts nothing.
private const val RECORD = "INSERT INTO processed_events (consumer, event_id) VALUES (:consumer, :eventId) ON CONFLICT DO NOTHING"

private const val PRUNE = """
DELETE FROM processed_events WHERE ctid IN (
    SELECT ctid FROM processed_events WHERE processed_at < :cutoff LIMIT :limit
)
"""
