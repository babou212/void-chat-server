package org.voidchat.common.observability

import io.micrometer.observation.Observation
import io.micrometer.observation.ObservationRegistry
import io.opentelemetry.api.trace.SpanKind
import io.opentelemetry.sdk.trace.SpanProcessor
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.SpringBootConfiguration
import org.springframework.boot.autoconfigure.EnableAutoConfiguration
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.context.annotation.Bean
import org.springframework.r2dbc.core.DatabaseClient
import org.springframework.r2dbc.core.awaitSingle
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.springframework.transaction.ReactiveTransactionManager
import org.springframework.transaction.reactive.TransactionalOperator
import org.springframework.transaction.reactive.executeAndAwait
import org.voidchat.common.grpc.ExportedSpans
import org.voidchat.common.outbox.OUTBOX_TEST_MIGRATIONS
import org.voidchat.common.outbox.OutboxTelemetry
import org.voidchat.common.outbox.appendOutbox
import org.voidchat.common.outbox.newTopic
import org.voidchat.common.outbox.pinged
import org.voidchat.common.testing.KafkaProbe
import org.voidchat.common.testing.ProbeRecord
import org.voidchat.common.testing.TestInfra
import org.voidchat.common.testing.eventuallyFound
import java.util.Optional
import java.util.UUID
import kotlin.test.assertEquals
import kotlin.test.assertNotEquals
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.time.Duration.Companion.seconds

/**
 * The trace of a change travels with its event: what the outbox stores and the relay publishes, in a service with
 * tracing on (Boot's OpenTelemetry configuration, every span sampled), against real Postgres and Kafka.
 */
@SpringBootTest(classes = [TracedOutboxTestApplication::class], properties = [OUTBOX_TEST_MIGRATIONS])
class OutboxTraceTest
    @Autowired
    constructor(
        private val db: DatabaseClient,
        private val observations: ObservationRegistry,
        private val spans: ExportedSpans,
        transactionManager: ReactiveTransactionManager,
    ) {
        private val transactions = TransactionalOperator.create(transactionManager)

        @Test
        fun `an append inside a span stores its traceparent, and the record is published in a child span whose traceparent it carries`() =
            runBlocking<Unit> {
                KafkaProbe().use { probe ->
                    val topic = probe.newTopic("traced")
                    val request = Observation.start("test.request", observations)
                    val (appendedIn, stored) =
                        request.openScope().use {
                            val current = currentTraceParent()
                            current to transactions.executeAndAwait { db.storedTraceParent(db.appendOutbox(topic, null, pinged(1))) }
                        }
                    request.stop()

                    val appended = assertNotNull(parseTraceParent(assertNotNull(appendedIn)).getOrNull())
                    assertEquals(appendedIn, stored)
                    val published = assertNotNull(parseTraceParent(assertNotNull(probe.single(topic).traceParent())).getOrNull())
                    assertEquals(appended.traceId, published.traceId, "The record continues the trace of the append")
                    assertNotEquals(appended.spanId, published.spanId, "The record names the relay's span, not the append's")
                    val publish = assertNotNull(eventuallyFound(5.seconds) { spans.all().find { it.spanId == published.spanId } })
                    assertEquals(OutboxTelemetry.PUBLISH, publish.name)
                    assertEquals(SpanKind.PRODUCER, publish.kind)
                    assertEquals(appended.spanId, publish.parentSpanId)
                }
            }

        @Test
        fun `an append outside any span stores no traceparent, and its record carries none`() =
            runBlocking<Unit> {
                KafkaProbe().use { probe ->
                    val topic = probe.newTopic("untraced")

                    // A list, since a transaction's result cannot be null: empty when the column is.
                    val stored =
                        transactions.executeAndAwait {
                            listOfNotNull(
                                db.storedTraceParent(db.appendOutbox(topic, null, pinged(2))),
                            )
                        }

                    assertEquals(emptyList(), stored)
                    assertNull(probe.single(topic).traceParent())
                }
            }

        /** The trace_parent column of the row of event [eventId], which must exist. */
        private suspend fun DatabaseClient.storedTraceParent(eventId: UUID): String? =
            sql("SELECT trace_parent FROM outbox WHERE event_id = :eventId")
                .bind("eventId", eventId)
                // A row cannot map to null, so the column comes as an Optional.
                .map { row -> Optional.ofNullable(row.get("trace_parent", String::class.java)) }
                .awaitSingle()
                .orElse(null)

        private fun KafkaProbe.single(topic: String): ProbeRecord {
            val records = collect(topic, timeout = 10.seconds, atLeast = 1)
            assertEquals(1, records.size, "Expected one record on $topic, got ${records.size}")
            return records.single()
        }

        private fun ProbeRecord.traceParent(): String? = headers().lastHeader(TRACE_PARENT_HEADER)?.value()?.decodeToString()

        companion object {
            @JvmStatic
            @DynamicPropertySource
            fun infra(registry: DynamicPropertyRegistry) = TestInfra.register(registry, database = "outbox_trace")
        }
    }

/**
 * The smallest service with a database, Kafka and tracing: Boot's auto-configuration and server/common's, with spans
 * exported as soon as they end, so tests can read them.
 */
@SpringBootConfiguration
@EnableAutoConfiguration
class TracedOutboxTestApplication {
    @Bean
    fun exportedSpans(): ExportedSpans = ExportedSpans()

    @Bean
    fun exportSpansAtOnce(spans: ExportedSpans): SpanProcessor = SimpleSpanProcessor.create(spans.exporter)
}
