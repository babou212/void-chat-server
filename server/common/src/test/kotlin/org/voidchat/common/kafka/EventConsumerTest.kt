package org.voidchat.common.kafka

import arrow.core.left
import arrow.core.right
import io.micrometer.core.instrument.MeterRegistry
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.test.context.TestConfiguration
import org.springframework.context.annotation.Bean
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.voidchat.common.events.EventHeaders
import org.voidchat.common.testing.KafkaProbe
import org.voidchat.common.testing.ProbeRecord
import org.voidchat.common.testing.TestInfra
import org.voidchat.common.testing.eventually
import org.voidchat.proto.canary.v1.CanaryEvent
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.seconds

/**
 * A service with one handler, against real Kafka: order, retries, the dead-letter topic and telemetry. The handler
 * applies every ping, rejects those from 400 to 499, and fails as the test plans. Each test uses its own pings.
 */
@SpringBootTest(
    classes = [ConsumerTestApplication::class, EventConsumerTest.Handlers::class],
    properties = [
        CONSUMER_TEST_MIGRATIONS,
        NO_OUTBOX_RELAY,
        "spring.application.name=$GROUP",
        "voidchat.kafka.consumer.retry.initial-interval=100ms",
        "voidchat.kafka.consumer.retry.max-interval=1s",
    ],
)
class EventConsumerTest
    @Autowired
    constructor(
        private val deliveries: Deliveries,
        private val meters: MeterRegistry,
    ) {
        @Test
        fun `a handler that fails transiently is retried and then succeeds, with no record skipped or reordered`() =
            runBlocking<Unit> {
                KafkaProbe().use { probe ->
                    val pings = 101L..105L
                    deliveries.failNext(102, times = 2)
                    deliveries.failNext(104, times = 1)
                    val retriedBefore = count(ConsumerTelemetry.RETRIED)

                    pings.forEach { probe.sendAcknowledged(TOPIC, ping(it).toByteArray()) }

                    assertTrue(eventually(30.seconds) { deliveries.applied(pings).size == 5 }, "Applied: ${deliveries.applied(pings)}")
                    assertEquals(listOf(101L, 102, 102, 102, 103, 104, 104, 105), deliveries.attempts(pings))
                    assertEquals(pings.toList(), deliveries.applied(pings))
                    assertEquals(retriedBefore + 3, count(ConsumerTelemetry.RETRIED))
                }
            }

        @Test
        fun `garbage bytes land in the dead-letter topic and the next valid record is processed`() =
            runBlocking<Unit> {
                KafkaProbe().use { probe ->
                    val garbage = "garbage".encodeToByteArray()

                    val sent = probe.sendAcknowledged(TOPIC, garbage)
                    probe.sendAcknowledged(TOPIC, ping(201).toByteArray())

                    assertTrue(
                        eventually(30.seconds) { deliveries.applied(201L..201L) == listOf(201L) },
                        "The record after the garbage was not applied",
                    )
                    val dead = deadLetter(sent.offset())
                    assertContentEquals(garbage, dead.value())
                    assertEquals(UndecodableRecordException::class.qualifiedName, dead.text(EXCEPTION_CLASS))
                    assertEquals(TOPIC, dead.text(ORIGINAL_TOPIC))
                    assertEquals(sent.partition(), dead.int(ORIGINAL_PARTITION))
                    assertEquals(GROUP, dead.text(ORIGINAL_GROUP))
                    // Its own headers travel with it.
                    assertNotNull(dead.headers().lastHeader(EventHeaders.EVENT_ID))
                }
            }

        @Test
        fun `a record with a missing or malformed event header lands in the dead-letter topic, unhandled`() =
            runBlocking<Unit> {
                KafkaProbe().use { probe ->
                    val withoutId = probe.sendAcknowledged(TOPIC, ping(301).toByteArray(), eventHeaders() - EventHeaders.EVENT_ID)
                    val badTime =
                        probe.sendAcknowledged(
                            TOPIC,
                            ping(302).toByteArray(),
                            eventHeaders() + (EventHeaders.OCCURRED_AT to "yesterday".encodeToByteArray()),
                        )
                    probe.sendAcknowledged(TOPIC, ping(303).toByteArray())

                    assertTrue(eventually(30.seconds) { deliveries.applied(303L..303L) == listOf(303L) })
                    assertEquals(listOf(303L), deliveries.attempts(301L..303L), "The handler saw a record it should not have")
                    assertEquals("Missing header event-id", deadLetter(withoutId.offset()).text(EXCEPTION_MESSAGE))
                    assertEquals("Malformed header occurred-at: 'yesterday'", deadLetter(badTime.offset()).text(EXCEPTION_MESSAGE))
                }
            }

        @Test
        fun `an event the handler rejects lands in the dead-letter topic with the reason, and the next one is processed`() =
            runBlocking<Unit> {
                KafkaProbe().use { probe ->
                    val rejectedBefore = count(ConsumerTelemetry.DEAD_LETTERED, "reason", "rejected")

                    val rejected = probe.sendAcknowledged(TOPIC, ping(401).toByteArray())
                    probe.sendAcknowledged(TOPIC, ping(501).toByteArray())

                    assertTrue(eventually(30.seconds) { deliveries.applied(501L..501L) == listOf(501L) })
                    assertEquals(listOf(401L), deliveries.attempts(401L..401L), "A rejection is not retried")
                    val dead = deadLetter(rejected.offset())
                    assertEquals(RejectedRecordException::class.qualifiedName, dead.text(EXCEPTION_CLASS))
                    assertEquals("Rejected: ping 401 is not welcome", dead.text(EXCEPTION_MESSAGE))
                    assertEquals(ping(401), CanaryEvent.parseFrom(dead.value()))
                    assertEquals(rejectedBefore + 1, count(ConsumerTelemetry.DEAD_LETTERED, "reason", "rejected"))
                }
            }

        @Test
        fun `consumer lag, record counts and an observation per delivery are recorded`() =
            runBlocking<Unit> {
                KafkaProbe().use { probe ->
                    val processedBefore = count(ConsumerTelemetry.PROCESSED)

                    probe.sendAcknowledged(TOPIC, ping(601).toByteArray())

                    assertTrue(eventually(30.seconds) { deliveries.applied(601L..601L) == listOf(601L) })
                    assertTrue(eventually(5.seconds) { count(ConsumerTelemetry.PROCESSED) > processedBefore })
                    val lag = meters.meters.filter { it.id.name.startsWith("kafka.consumer.") && "records.lag" in it.id.name }
                    assertTrue(lag.isNotEmpty(), "No consumer lag metric among ${meters.meters.map { it.id.name }.toSortedSet()}")
                    assertTrue(lag.all { it.id.getTag("consumer") == GROUP }, "The lag metrics are not tagged with the consumer")
                    assertTrue((meters.find("spring.kafka.listener").timer()?.count() ?: 0) > 0, "No listener observation was recorded")
                }
            }

        private fun count(
            name: String,
            vararg tags: String,
        ): Double =
            meters
                .find(name)
                .tag("topic", TOPIC)
                .tags(*tags)
                .counter()
                ?.count() ?: 0.0

        /**
         * The dead letter of the record at [offset] of the topic's only partition. The listener waits for the dead
         * letter to be acknowledged before it takes the next record, so once a later record is applied, it is there.
         */
        private fun deadLetter(offset: Long): ProbeRecord {
            val found = readToEnd(deadLetterTopic(TOPIC, GROUP)).filter { it.long(ORIGINAL_OFFSET) == offset }
            return assertNotNull(found.singleOrNull(), "Expected one dead letter for offset $offset, found ${found.size}")
        }

        @TestConfiguration(proxyBeanMethods = false)
        class Handlers {
            @Bean
            fun deliveries(): Deliveries = Deliveries()

            @Bean
            fun pings(deliveries: Deliveries): EventHandler<CanaryEvent> =
                EventHandler(TOPIC, CanaryEvent.parser()) { event ->
                    val id = event.value.pinged.id
                    deliveries.attempt(id)
                    if (id in REJECTED) {
                        Rejected("ping $id is not welcome").left()
                    } else {
                        deliveries.applied(id)
                        Unit.right()
                    }
                }
        }

        companion object {
            val TOPIC = newTopic("consumer")
            private val REJECTED = 400L..499L
            private const val EXCEPTION_CLASS = "kafka_dlt-exception-fqcn"
            private const val EXCEPTION_MESSAGE = "kafka_dlt-exception-message"
            private const val ORIGINAL_TOPIC = "kafka_dlt-original-topic"
            private const val ORIGINAL_PARTITION = "kafka_dlt-original-partition"
            private const val ORIGINAL_OFFSET = "kafka_dlt-original-offset"
            private const val ORIGINAL_GROUP = "kafka_dlt-original-consumer-group"

            @JvmStatic
            @DynamicPropertySource
            fun infra(registry: DynamicPropertyRegistry) = TestInfra.register(registry, database = "event_consumers")
        }
    }

private const val GROUP = "consumer-test"
