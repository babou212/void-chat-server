package org.voidchat.common.outbox

import com.google.protobuf.MessageLite
import io.r2dbc.spi.Readable
import kotlinx.coroutines.flow.toList
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.header.Header
import org.apache.kafka.common.header.internals.RecordHeader
import org.springframework.r2dbc.core.DatabaseClient
import org.springframework.r2dbc.core.awaitRowsUpdated
import org.springframework.r2dbc.core.awaitSingle
import org.springframework.r2dbc.core.flow
import org.voidchat.common.events.EventHeaders
import java.time.Instant
import java.util.UUID

/** The Postgres channel the outbox is announced on: appends NOTIFY it, the leading relay LISTENs to it. */
internal const val OUTBOX_CHANNEL = "outbox"

/**
 * An event waiting in the outbox table. Rows are published in [id] order. [createdAt] is the start of the transaction
 * that appended the row, and is published as the occurred-at header.
 */
data class OutboxRow(
    val id: Long,
    val eventId: UUID,
    val topic: String,
    val key: ByteArray?,
    val payload: ByteArray,
    val createdAt: Instant,
) {
    // The key and payload are arrays, so equality compares their content rather than their identity.
    override fun equals(other: Any?): Boolean =
        other is OutboxRow &&
            id == other.id &&
            eventId == other.eventId &&
            topic == other.topic &&
            key.contentEquals(other.key) &&
            payload.contentEquals(other.payload) &&
            createdAt == other.createdAt

    override fun hashCode(): Int = listOf(id, eventId, topic, key.contentHashCode(), payload.contentHashCode(), createdAt).hashCode()
}

/**
 * Appends [event] to the outbox: [OutboxRelay] publishes it to [topic] under [key] once, and only if, the caller's
 * transaction commits. Returns the event id the record will carry.
 *
 * Call it inside the transaction that makes the change the event describes, for instance in
 * `TransactionalOperator.executeAndAwait`, after the change itself. The row also announces itself with
 * `pg_notify('outbox', '')`; Postgres delivers that only on commit, and then the relay wakes at once.
 *
 * Append an entity's event while holding that entity's row lock (the `UPDATE` of the change, or `SELECT ... FOR
 * UPDATE`). Then two transactions on one entity append in the order they commit, and since the relay publishes in
 * append order, the events for one key reach Kafka in commit order.
 */
suspend fun DatabaseClient.appendOutbox(
    topic: String,
    key: ByteArray?,
    event: MessageLite,
): UUID = appendOutbox(topic, key, event.toByteArray())

/** [appendOutbox] for a payload that is already serialized. */
suspend fun DatabaseClient.appendOutbox(
    topic: String,
    key: ByteArray?,
    payload: ByteArray,
): UUID =
    sql(APPEND)
        .bind("topic", topic)
        .let { spec -> if (key == null) spec.bindNull("key", ByteArray::class.java) else spec.bind("key", key) }
        .bind("payload", payload)
        .map { row -> row.required<UUID>("event_id") }
        .awaitSingle()

/** The first [limit] rows of the outbox, in id order. */
suspend fun DatabaseClient.readOutbox(limit: Int): List<OutboxRow> =
    sql(READ)
        .bind("limit", limit)
        .map { row ->
            OutboxRow(
                id = row.required("id"),
                eventId = row.required("event_id"),
                topic = row.required("topic"),
                key = row.get("key", ByteArray::class.java),
                payload = row.required("payload"),
                createdAt = row.required("created_at"),
            )
        }.flow()
        .toList()

/** Deletes the rows with these [ids], and returns how many there were. */
suspend fun DatabaseClient.deleteOutbox(ids: List<Long>): Long =
    sql(DELETE)
        .bind("ids", ids.toTypedArray())
        .fetch()
        .awaitRowsUpdated()

/** The record this row is published as: its topic, key and payload, with the event-id and occurred-at headers. */
fun OutboxRow.toProducerRecord(): ProducerRecord<ByteArray?, ByteArray> =
    ProducerRecord(
        topic,
        // Partitioned by key; timestamped by the producer when it is sent.
        null,
        null,
        key,
        payload,
        listOf<Header>(
            RecordHeader(EventHeaders.EVENT_ID, EventHeaders.encodeEventId(eventId)),
            RecordHeader(EventHeaders.OCCURRED_AT, EventHeaders.encodeOccurredAt(createdAt)),
        ),
    )

/** After reading [read] rows with a limit of [batchSize]: a full batch means more rows may be waiting. */
fun moreMayBeWaiting(
    read: Int,
    batchSize: Int,
): Boolean = read >= batchSize

private inline fun <reified T : Any> Readable.required(column: String): T =
    checkNotNull(get(column, T::class.javaObjectType)) { "outbox.$column is null" }

// One round trip: the insert, and the notification, which Postgres sends only if the transaction commits (once per
// transaction, however many rows it appends).
private const val APPEND = """
WITH appended AS (
    INSERT INTO outbox (topic, key, payload) VALUES (:topic, :key, :payload) RETURNING event_id
)
SELECT event_id, pg_notify('$OUTBOX_CHANNEL', '') FROM appended
"""

private const val READ = "SELECT id, event_id, topic, key, payload, created_at FROM outbox ORDER BY id LIMIT :limit"

// By id, never "id <= max": a row with a lower id may commit after this batch was read.
private const val DELETE = "DELETE FROM outbox WHERE id = ANY(:ids)"
