package org.voidchat.common.idempotency

import arrow.core.Either
import kotlinx.coroutines.CoroutineName
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.delay
import kotlinx.coroutines.job
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeoutOrNull
import org.apache.commons.logging.LogFactory
import org.springframework.context.SmartLifecycle
import org.springframework.r2dbc.core.DatabaseClient
import java.time.Clock
import java.util.concurrent.atomic.AtomicReference
import kotlin.time.Duration.Companion.seconds
import kotlin.time.toKotlinDuration

/**
 * Deletes processed events past their retention: once at start, then every prune interval, for as long as it runs.
 * Every instance of a service runs one; the delete is idempotent, so overlapping runs only repeat each other. A failed
 * run is counted and logged, and the next one comes at the next interval.
 */
class ProcessedEventsPruner(
    private val db: DatabaseClient,
    private val settings: IdempotencyProperties,
    private val telemetry: IdempotencyTelemetry,
    private val clock: Clock,
) : SmartLifecycle {
    private val active = AtomicReference<CoroutineScope?>(null)

    @Synchronized
    override fun start() {
        if (active.get() == null) {
            val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default + CoroutineName("processed-events-pruner"))
            scope.launch { pruneEveryInterval() }
            active.set(scope)
        }
    }

    @Synchronized
    override fun stop() {
        active.getAndSet(null)?.let { scope ->
            runBlocking { withTimeoutOrNull(STOP_TIMEOUT) { scope.coroutineContext.job.cancelAndJoin() } }
        }
    }

    override fun isRunning(): Boolean = active.get() != null

    override fun getPhase(): Int = PHASE

    /** Deletes what is past retention now, and returns how many rows that was, or why it failed. */
    suspend fun prune(): Either<Throwable, Long> =
        telemetry
            .prune { db.pruneProcessedEvents(pruneCutoff(clock.instant(), settings.retention), settings.pruneBatchSize) }
            .onLeft { failure -> log.warn("Pruning processed events failed; trying again in ${settings.pruneInterval}", failure) }

    private tailrec suspend fun pruneEveryInterval() {
        prune()
        delay(settings.pruneInterval.toKotlinDuration())
        pruneEveryInterval()
    }

    private companion object {
        // A lower phase starts earlier and stops later. Like the outbox relay's, this one is below the web server's
        // graceful shutdown and stop and the Kafka listener containers, so the pruner stops only once the requests and
        // deliveries in flight, which write the processed-events table, have finished.
        const val PHASE: Int = SmartLifecycle.DEFAULT_PHASE - 4096
        val STOP_TIMEOUT = 5.seconds
        val log = LogFactory.getLog(ProcessedEventsPruner::class.java)
    }
}
