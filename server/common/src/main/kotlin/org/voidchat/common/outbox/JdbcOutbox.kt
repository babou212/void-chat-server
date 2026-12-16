package org.voidchat.common.outbox

import com.google.protobuf.MessageLite
import org.springframework.jdbc.core.simple.JdbcClient
import org.voidchat.common.observability.currentTraceParent
import java.sql.Types
import java.util.UUID

/**
 * Appends [event] to the outbox over JDBC, for a servlet service (identity): the same row and the same notification as
 * the R2DBC [DatabaseClient.appendOutbox][org.springframework.r2dbc.core.DatabaseClient], so the same relay publishes
 * it to [topic] under [key] once, and only if, the caller's transaction commits. Returns the event id the record will
 * carry. It blocks, as JDBC does: call it on the request's (virtual) thread, not from a coroutine.
 *
 * Call it inside the JDBC transaction that makes the change the event describes (a `@Transactional` method or a
 * `TransactionTemplate`), after the change itself: [JdbcClient] takes part in the transaction Spring holds for the
 * thread. Outside of one, the row commits on its own and is published at once. The ordering rule of the R2DBC append
 * holds here too: append an entity's event while holding that entity's row lock.
 *
 * The row keeps [traceParent], by default the span current on the calling thread ([currentTraceParent]): the request's,
 * since a servlet request keeps its thread. The relay publishes the event in that trace.
 */
fun JdbcClient.appendOutbox(
    topic: String,
    key: ByteArray?,
    event: MessageLite,
    traceParent: String? = currentTraceParent(),
): UUID = appendOutbox(topic, key, event.toByteArray(), traceParent)

/** [appendOutbox] for a payload that is already serialized. */
fun JdbcClient.appendOutbox(
    topic: String,
    key: ByteArray?,
    payload: ByteArray,
    traceParent: String? = currentTraceParent(),
): UUID =
    sql(APPEND_OUTBOX_SQL)
        .param("topic", topic)
        // Typed, so that a null key is a null bytea and a null traceparent a null text.
        .param("key", key, Types.BINARY)
        .param("payload", payload, Types.BINARY)
        .param("traceParent", traceParent, Types.VARCHAR)
        .query { row, _ -> checkNotNull(row.getObject("event_id", UUID::class.java)) { "outbox.event_id is null" } }
        .single()
