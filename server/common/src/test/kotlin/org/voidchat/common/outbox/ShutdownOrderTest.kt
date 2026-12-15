package org.voidchat.common.outbox

import io.r2dbc.postgresql.PostgresqlConnectionConfiguration
import io.r2dbc.postgresql.PostgresqlConnectionFactory
import org.apache.kafka.clients.producer.MockProducer
import org.springframework.boot.web.server.context.WebServerApplicationContext
import org.springframework.context.SmartLifecycle
import org.springframework.kafka.listener.AbstractMessageListenerContainer
import org.springframework.r2dbc.core.DatabaseClient
import org.voidchat.common.idempotency.IdempotencyProperties
import org.voidchat.common.idempotency.IdempotencyTelemetry
import org.voidchat.common.idempotency.ProcessedEventsPruner
import java.time.Clock
import kotlin.test.Test
import kotlin.test.assertTrue

/**
 * Spring stops lifecycles from the highest phase down: the Kafka listener containers, the web server's graceful
 * shutdown (requests in flight finish), the web server, and only then the outbox relay and the processed-events
 * pruner, so they outlive the work that appends to the outbox. Nothing here starts or connects.
 */
class ShutdownOrderTest {
    private val postgres =
        PostgresqlConnectionFactory(
            PostgresqlConnectionConfiguration
                .builder()
                .host("localhost")
                .username("unused")
                .build(),
        )

    private val stopFirst =
        mapOf(
            "the web server's graceful shutdown" to WebServerApplicationContext.GRACEFUL_SHUTDOWN_PHASE,
            "the web server" to WebServerApplicationContext.START_STOP_LIFECYCLE_PHASE,
            "the Kafka listener containers" to AbstractMessageListenerContainer.DEFAULT_PHASE,
        )

    @Test
    fun `the outbox relay stops after the web server and the Kafka listener containers`() {
        val relay = OutboxRelay(postgres, { MockProducer() }, OutboxProperties(), OutboxTelemetry.noop(), Clock.systemUTC())

        assertStopsAfter(relay)
    }

    @Test
    fun `the processed-events pruner stops after the web server and the Kafka listener containers`() {
        val pruner =
            ProcessedEventsPruner(DatabaseClient.create(postgres), IdempotencyProperties(), IdempotencyTelemetry.noop(), Clock.systemUTC())

        assertStopsAfter(pruner)
    }

    // A lower phase stops later.
    private fun assertStopsAfter(lifecycle: SmartLifecycle) =
        stopFirst.forEach { (what, phase) ->
            assertTrue(
                lifecycle.phase < phase,
                "${lifecycle::class.simpleName} (phase ${lifecycle.phase}) stops before $what (phase $phase)",
            )
        }
}
