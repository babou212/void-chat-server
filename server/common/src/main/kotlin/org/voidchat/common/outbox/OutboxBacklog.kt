package org.voidchat.common.outbox

import arrow.core.Either
import kotlinx.coroutines.CoroutineName
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.withTimeoutOrNull
import org.apache.commons.logging.LogFactory
import org.springframework.context.SmartLifecycle
import org.springframework.r2dbc.core.DatabaseClient
import org.springframework.r2dbc.core.awaitSingle
import java.time.Clock
import java.time.Duration
import java.time.Instant
import java.util.concurrent.atomic.AtomicReference
import kotlin.time.toKotlinDuration

/** The rows waiting in the outbox, and how long the oldest of them has waited ([Duration.ZERO] when there are none). */
data class OutboxBacklog(
    val rows: Long,
    val oldestAge: Duration,
)

/**
 * The backlog of [rows] rows, the oldest appended in a transaction that started at [oldest] (null when there are no
 * rows), as of [now]. An age that clock skew would make negative is zero. Pure.
 */
fun outboxBacklogOf(
    rows: Long,
    oldest: Instant?,
    now: Instant,
): OutboxBacklog = OutboxBacklog(rows, oldest?.let { Duration.between(it, now).coerceAtLeast(Duration.ZERO) } ?: Duration.ZERO)

/** Reads the outbox's backlog, as of [now]. */
suspend fun DatabaseClient.readOutboxBacklog(now: () -> Instant): OutboxBacklog =
    sql("SELECT count(*) AS waiting, min(created_at) AS oldest FROM outbox")
        .map { row -> (row.get("waiting", java.lang.Long::class.java)?.toLong() ?: 0L) to row.get("oldest", Instant::class.java) }
        .awaitSingle()
        .let { (rows, oldest) -> outboxBacklogOf(rows, oldest, now()) }

/**
 * Samples the outbox's backlog every [interval] through [db] (the service's pool), and reports it as
 * `voidchat.outbox.backlog` and `voidchat.outbox.oldest.age` ([OutboxTelemetry.watchBacklog]). Every instance of a
 * service samples, leader or not, so the gauges do not depend on which instance leads; they read NaN until the first
 * sample and after a sample fails (the database is unreachable, or did not answer within [interval]).
 */
class OutboxBacklogSampler(
    private val db: DatabaseClient,
    private val interval: Duration,
    private val telemetry: OutboxTelemetry,
    private val clock: Clock,
) : SmartLifecycle {
    private val latest = AtomicReference<OutboxBacklog?>(null)
    private val sampling = AtomicReference<CoroutineScope?>(null)

    /** The backlog as last sampled, or null before the first sample and after a failed one. */
    fun latest(): OutboxBacklog? = latest.get()

    @Synchronized
    override fun start() {
        if (sampling.get() == null) {
            telemetry.watchBacklog(::latest)
            val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default + CoroutineName("outbox-backlog"))
            scope.launch { sampleEvery(interval.toKotlinDuration()) }
            sampling.set(scope)
        }
    }

    @Synchronized
    override fun stop() {
        sampling.getAndSet(null)?.cancel()
    }

    override fun isRunning(): Boolean = sampling.get() != null

    private tailrec suspend fun sampleEvery(period: kotlin.time.Duration) {
        val sampled =
            Either
                .catch { withTimeoutOrNull(period) { db.readOutboxBacklog(clock::instant) } }
                .onLeft { failure -> log.debug("Could not sample the outbox backlog", failure) }
                .getOrNull()
        latest.set(sampled)
        delay(period)
        sampleEvery(period)
    }

    private companion object {
        val log = LogFactory.getLog(OutboxBacklogSampler::class.java)
    }
}
