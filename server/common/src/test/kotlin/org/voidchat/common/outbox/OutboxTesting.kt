package org.voidchat.common.outbox

import org.springframework.context.SmartLifecycle
import org.springframework.r2dbc.core.DatabaseClient
import org.springframework.r2dbc.core.await
import org.springframework.r2dbc.core.awaitSingle
import org.voidchat.common.testing.KafkaProbe
import org.voidchat.common.testing.ProbeRecord
import org.voidchat.proto.canary.v1.CanaryEvent
import org.voidchat.proto.canary.v1.canaryEvent
import org.voidchat.proto.canary.v1.pinged
import java.util.UUID

/** The outbox tests' own migrations; server/common adds the common ones, the outbox table among them. */
const val OUTBOX_TEST_MIGRATIONS = "spring.flyway.locations=classpath:db/migration/outbox-test"

/** A topic no other test uses, created with [partitions] partitions. */
fun KafkaProbe.newTopic(
    name: String,
    partitions: Int = 1,
): String = "$name-${UUID.randomUUID()}".also { createTopic(it, partitions) }

/** A canary event that carries [id], so a test can tell which append a record came from. */
fun pinged(id: Long): CanaryEvent =
    canaryEvent {
        pinged =
            pinged {
                this.id = id
                userId = 7
                text = "ping $id"
            }
    }

fun ProbeRecord.pingedId(): Long = CanaryEvent.parseFrom(value()).pinged.id

/** How many rows for [topic] are still in the outbox. */
suspend fun DatabaseClient.outboxRows(topic: String): Long =
    sql("SELECT count(*) AS n FROM outbox WHERE topic = :topic")
        .bind("topic", topic)
        .map { row -> checkNotNull(row.get("n", Long::class.javaObjectType)) }
        .awaitSingle()

suspend fun DatabaseClient.newEntity(): UUID =
    UUID.randomUUID().also { id -> sql("INSERT INTO entity (id, version) VALUES (:id, 0)").bind("id", id).await() }

/** Bumps the entity's version, which locks its row until the transaction ends, and returns the new version. */
suspend fun DatabaseClient.bumpVersion(id: UUID): Long =
    sql("UPDATE entity SET version = version + 1 WHERE id = :id RETURNING version")
        .bind("id", id)
        .map { row -> checkNotNull(row.get("version", Long::class.javaObjectType)) }
        .awaitSingle()

/** Runs [block] with this lifecycle (a relay, a pruner) started, and stops it afterwards, also when [block] throws. */
inline fun <L : SmartLifecycle, A> L.running(block: (L) -> A): A {
    start()
    return AutoCloseable(::stop).use { block(this) }
}
