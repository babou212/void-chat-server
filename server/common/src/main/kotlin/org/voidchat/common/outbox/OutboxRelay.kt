package org.voidchat.common.outbox

import arrow.core.Either
import arrow.core.raise.either
import arrow.core.right
import io.r2dbc.postgresql.PostgresqlConnectionFactory
import io.r2dbc.postgresql.api.PostgresqlConnection
import kotlinx.coroutines.CoroutineName
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.asFlow
import kotlinx.coroutines.flow.conflate
import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.merge
import kotlinx.coroutines.flow.onCompletion
import kotlinx.coroutines.flow.onEach
import kotlinx.coroutines.future.await
import kotlinx.coroutines.job
import kotlinx.coroutines.launch
import kotlinx.coroutines.reactive.asFlow
import kotlinx.coroutines.reactor.awaitSingle
import kotlinx.coroutines.reactor.awaitSingleOrNull
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import org.apache.commons.logging.LogFactory
import org.apache.kafka.clients.producer.Producer
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.clients.producer.RecordMetadata
import org.springframework.context.SmartLifecycle
import org.springframework.r2dbc.connection.SingleConnectionFactory
import org.springframework.r2dbc.core.DatabaseClient
import org.springframework.r2dbc.core.await
import org.springframework.r2dbc.core.awaitSingle
import java.io.IOException
import java.time.Clock
import java.util.concurrent.CompletableFuture
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicReference
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds
import kotlin.time.toJavaDuration
import kotlin.time.toKotlinDuration

/** Kafka did not acknowledge every record of a batch. The rows stay, to be published again. */
data class PublishFailed(
    val cause: Throwable,
)

/**
 * Publishes what [appendOutbox] wrote, in id order, and deletes it once Kafka has acknowledged it.
 *
 * One relay per database leads: the one whose dedicated connection holds a Postgres advisory lock. Each relay opens
 * its connection on [connections], outside any pool, and the others try for the lock again every poll interval. The
 * leader LISTENs on that connection and also reads and deletes through it, so a leader that lost its connection
 * cannot touch the table.
 *
 * The lock lasts as long as the leader's session, so both ends watch the connection. Postgres probes it with TCP
 * keepalives ([LEADER_SESSION]): when the leader's host dies or is cut off, Postgres ends the session within about
 * 25 s, which frees the lock for the others. The relay gives connecting and every query on the connection the query
 * timeout, and one that does not answer in time counts as a lost connection: the relay closes it, stops leading, and
 * after a poll interval campaigns again. So a leader cut off from its database stops leading within a poll interval
 * and a query timeout (11 s with the defaults), before Postgres frees the lock.
 *
 * The leader wakes on every notification and every poll interval. Each wake drains: it reads up to batch-size rows,
 * sends them all, waits for every acknowledgement, deletes those rows, and goes on while it reads full batches.
 * Publishing comes before deleting, so delivery is at least once. When Kafka fails, the rows stay and the relay
 * tries again after [RETRY_PAUSE]. It awaits a send that is in flight rather than sending again, and the producer
 * is idempotent, so a Kafka outage shorter than the producer's delivery timeout ends with each record published
 * exactly once.
 */
class OutboxRelay(
    private val connections: PostgresqlConnectionFactory,
    private val newProducer: () -> Producer<ByteArray?, ByteArray>,
    private val settings: OutboxProperties,
    private val telemetry: OutboxTelemetry,
    private val clock: Clock,
) : SmartLifecycle {
    private val active = AtomicReference<Active?>(null)
    private val leading = AtomicBoolean(false)
    private val queryTimeout = settings.queryTimeout.toKotlinDuration()

    /** Whether this relay holds the leader lock, as far as it knows. */
    val isLeader: Boolean get() = leading.get()

    @Synchronized
    override fun start() {
        if (active.get() == null) {
            val producer = newProducer()
            // Dispatchers.IO: a send blocks while the producer waits for a topic's metadata.
            val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO + CoroutineName("outbox-relay"))
            scope.launch { campaign(producer) }
            active.set(Active(scope, producer))
        }
    }

    @Synchronized
    override fun stop() {
        active.getAndSet(null)?.let { (scope, producer) ->
            runBlocking { withTimeoutOrNull(STOP_TIMEOUT) { scope.coroutineContext.job.cancelAndJoin() } }
            producer.close(STOP_TIMEOUT.toJavaDuration())
        }
    }

    override fun isRunning(): Boolean = active.get() != null

    override fun getPhase(): Int = PHASE

    /** Connects, waits for the lock, leads until the connection is lost, and after a poll interval does it again. */
    private tailrec suspend fun campaign(producer: Producer<ByteArray?, ByteArray>) {
        Either.catch { holdLeadership(producer) }.onLeft { failure ->
            telemetry.connectionFailed()
            log.warn("Outbox relay lost its database connection; trying again in ${settings.pollInterval}", failure)
        }
        delay(settings.pollInterval.toKotlinDuration())
        campaign(producer)
    }

    private suspend fun holdLeadership(producer: Producer<ByteArray?, ByteArray>) =
        connections.withLeaderConnection(queryTimeout) { connection, db ->
            try {
                awaitLeaderLock(db)
                lead(connection, db, producer)
            } finally {
                // Before the connection closes, which releases the lock.
                leading.set(false)
            }
        }

    private tailrec suspend fun awaitLeaderLock(db: DatabaseClient) {
        if (!within(queryTimeout) { db.tryLeaderLock() }) {
            delay(settings.pollInterval.toKotlinDuration())
            awaitLeaderLock(db)
        }
    }

    private suspend fun lead(
        connection: PostgresqlConnection,
        db: DatabaseClient,
        producer: Producer<ByteArray?, ByteArray>,
    ) {
        leading.set(true)
        log.info("Outbox relay is now the leader for its database")
        within(queryTimeout) { db.sql("LISTEN $OUTBOX_CHANNEL").await() }
        wakeUps(connection).collect { drainUntilPublished(db, producer) }
    }

    /**
     * Right away (rows may have waited for a leader), on every notification, and every poll interval; wake-ups that
     * come while the relay drains are merged into one. Fails when the connection closes.
     */
    private fun wakeUps(connection: PostgresqlConnection): Flow<Unit> =
        merge(
            flowOf(Unit),
            connection.notifications
                // The driver fails the stream when notifications outrun demand. They are only wake-up calls, so
                // take them all and keep the latest.
                .onBackpressureLatest()
                .asFlow()
                .map { }
                .onCompletion { cause -> if (cause == null) error("The outbox relay's leader connection closed") },
            ticks(settings.pollInterval.toKotlinDuration()),
        ).conflate()

    /** Drains the outbox; when Kafka fails, keeps the rows, pauses [RETRY_PAUSE], and drains again. */
    private tailrec suspend fun drainUntilPublished(
        db: DatabaseClient,
        producer: Producer<ByteArray?, ByteArray>,
    ) {
        val drained = drain(db, producer)
        if (drained is Either.Left) {
            log.warn("Outbox relay could not publish; trying again in $RETRY_PAUSE", drained.value.cause)
            delay(RETRY_PAUSE)
            drainUntilPublished(db, producer)
        }
    }

    private tailrec suspend fun drain(
        db: DatabaseClient,
        producer: Producer<ByteArray?, ByteArray>,
    ): Either<PublishFailed, Unit> {
        val batch = within(queryTimeout) { db.readOutbox(settings.batchSize) }
        val relayed = if (batch.isEmpty()) Unit.right() else relay(db, producer, batch)
        return if (relayed.isRight() && moreMayBeWaiting(batch.size, settings.batchSize)) drain(db, producer) else relayed
    }

    /** Publishes [batch], then deletes its rows and counts them; the rows stay if Kafka did not take every record. */
    private suspend fun relay(
        db: DatabaseClient,
        producer: Producer<ByteArray?, ByteArray>,
        batch: List<OutboxRow>,
    ): Either<PublishFailed, Unit> =
        telemetry.batch(batch.size) {
            either {
                producer.publish(batch, telemetry).bind()
                within(queryTimeout) { db.deleteOutbox(batch.map(OutboxRow::id)) }
                telemetry.published(batch.map(OutboxRow::createdAt), clock.instant())
            }
        }

    private data class Active(
        val scope: CoroutineScope,
        val producer: Producer<ByteArray?, ByteArray>,
    )

    companion object {
        /** The pause after Kafka failed to take a batch. */
        val RETRY_PAUSE: Duration = 1.seconds

        /**
         * The advisory lock key that elects the leader: "voidoutb" in ASCII. Advisory locks are per database, and
         * every service has its own database, so one constant serves all of them.
         */
        const val LEADER_LOCK: Long = 0x766f_6964_6f75_7462

        /**
         * The relay's lifecycle phase. A lower phase starts earlier and stops later: this one is below the web
         * server's graceful shutdown and stop (Boot's WebServerApplicationContext phases) and the Kafka listener
         * containers (Spring Kafka's AbstractMessageListenerContainer.DEFAULT_PHASE), so the relay still publishes
         * the rows that requests and deliveries in flight append while they finish.
         */
        const val PHASE: Int = SmartLifecycle.DEFAULT_PHASE - 4096

        private val STOP_TIMEOUT = 5.seconds
        private val log = LogFactory.getLog(OutboxRelay::class.java)
    }
}

/**
 * Has Postgres probe the leader connection with TCP keepalives after 10 s without traffic, then every 5 s, and end
 * the session after 3 unanswered probes, or once data it sent has gone unacknowledged for 25 s (keepalives do not
 * run while a notification to the leader waits for its acknowledgement). So a leader whose host died or was cut off
 * loses its session, and the lock with it, within about 25 s rather than the operating system's two hours.
 */
internal const val LEADER_SESSION =
    "SET tcp_keepalives_idle = 10; SET tcp_keepalives_interval = 5; SET tcp_keepalives_count = 3; SET tcp_user_timeout = 25000"

/**
 * Opens a connection on this factory, outside any pool, applies [LEADER_SESSION] to it, runs [block] with the
 * connection and a client on it, and closes it however [block] ends, which also releases any advisory lock it
 * took. Connecting, the settings and closing each get [timeout], like every query of the relay.
 */
internal suspend fun <A> PostgresqlConnectionFactory.withLeaderConnection(
    timeout: Duration,
    block: suspend (PostgresqlConnection, DatabaseClient) -> A,
): A {
    val connection = within(timeout) { create().awaitSingle() }
    return try {
        val db = DatabaseClient.create(SingleConnectionFactory(connection, metadata, true))
        within(timeout) { db.sql(LEADER_SESSION).await() }
        block(connection, db)
    } finally {
        withContext(NonCancellable) { withTimeoutOrNull(timeout) { Either.catch { connection.close().awaitSingleOrNull() } } }
    }
}

/** The leader connection did not answer within the query timeout. The relay treats it as lost. */
internal class LeaderConnectionUnresponsive(
    timeout: Duration,
) : IOException("The outbox relay's database connection did not answer within $timeout")

/**
 * [query] on the leader connection, or [LeaderConnectionUnresponsive] if it has not answered within [timeout].
 * [query] cannot return null, so a null from withTimeoutOrNull means that the timeout ran out.
 */
private suspend fun <A : Any> within(
    timeout: Duration,
    query: suspend () -> A,
): A = withTimeoutOrNull(timeout) { query() } ?: throw LeaderConnectionUnresponsive(timeout)

/**
 * Sends the record of every row, each in the trace its row was appended in ([OutboxTelemetry.publishing]), then waits
 * for every acknowledgement, failed or not, so that nothing from this batch is still in flight when the caller decides
 * what to do next.
 */
internal suspend fun Producer<ByteArray?, ByteArray>.publish(
    rows: List<OutboxRow>,
    telemetry: OutboxTelemetry,
): Either<PublishFailed, List<RecordMetadata>> =
    awaitAll(
        rows.map { row ->
            telemetry.publishing(row.traceParent) { traceParent -> sendAcknowledged(row.toProducerRecord(traceParent)) }
        },
    )

/** Waits for every acknowledgement, failed or not; the first failure, if any, is the outcome. */
private suspend fun awaitAll(acknowledgements: List<CompletableFuture<RecordMetadata>>): Either<PublishFailed, List<RecordMetadata>> {
    val outcomes = acknowledgements.map { acknowledgement -> Either.catch { acknowledgement.await() } }
    return either { outcomes.map { it.mapLeft(::PublishFailed).bind() } }
}

private fun <K, V> Producer<K, V>.sendAcknowledged(record: ProducerRecord<K, V>): CompletableFuture<RecordMetadata> {
    val acknowledged = CompletableFuture<RecordMetadata>()
    Either
        .catch {
            send(record) { metadata, error ->
                if (error == null) acknowledged.complete(metadata) else acknowledged.completeExceptionally(error)
            }
        }.onLeft { acknowledged.completeExceptionally(it) }
    return acknowledged
}

private fun ticks(period: Duration): Flow<Unit> = generateSequence { }.asFlow().onEach { delay(period) }

private suspend fun DatabaseClient.tryLeaderLock(): Boolean =
    sql("SELECT pg_try_advisory_lock(:key) AS locked")
        .bind("key", OutboxRelay.LEADER_LOCK)
        .map { row -> row.get("locked", Boolean::class.javaObjectType) == true }
        .awaitSingle()
