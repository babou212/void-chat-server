package org.voidchat.canary

import org.springframework.r2dbc.core.DatabaseClient
import org.springframework.r2dbc.core.await
import org.voidchat.common.events.Topics
import org.voidchat.common.events.toEventKey
import org.voidchat.common.outbox.appendOutbox
import org.voidchat.proto.canary.v1.CanaryEvent
import org.voidchat.proto.canary.v1.Pinged
import org.voidchat.proto.canary.v1.canaryEvent
import org.voidchat.proto.canary.v1.pinged
import org.voidchat.protocol.Snowflake
import java.util.UUID

/** A ping [userId] posted. When it was posted is the time in [id]; the table derives `created_at` from it. */
data class Ping(
    val id: Snowflake,
    val userId: Snowflake,
    val text: PingText,
)

/** The event that says [this] ping was posted. Pure. */
fun Ping.toPinged(): Pinged {
    val ping = this
    return pinged {
        id = ping.id.value
        userId = ping.userId.value
        text = ping.text.value
    }
}

/** [toPinged] as the value of a `canary.events` record. Pure. */
fun Ping.toEvent(): CanaryEvent {
    val event = toPinged()
    return canaryEvent { pinged = event }
}

/**
 * Stores [ping] and appends its [CanaryEvent] to the outbox for `canary.events`, keyed by the user id. Call it inside
 * a transaction, so that the row and the event commit, or roll back, together. Returns the event id.
 */
suspend fun DatabaseClient.recordPing(ping: Ping): UUID {
    insertPing(ping)
    return appendOutbox(Topics.CANARY_EVENTS, ping.userId.toEventKey(), ping.toEvent())
}

/** Inserts [ping] into the pings table; `created_at` is computed from the id. */
suspend fun DatabaseClient.insertPing(ping: Ping): Unit =
    sql(INSERT)
        .bind("id", ping.id.value)
        .bind("userId", ping.userId.value)
        .bind("text", ping.text.value)
        .await()

private const val INSERT = "INSERT INTO pings (id, user_id, text) VALUES (:id, :userId, :text)"
