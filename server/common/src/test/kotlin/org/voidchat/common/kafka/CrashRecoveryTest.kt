package org.voidchat.common.kafka

import arrow.core.Either
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.test.context.TestConfiguration
import org.springframework.context.annotation.Bean
import org.springframework.r2dbc.core.DatabaseClient
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.voidchat.common.idempotency.ProcessedEvents
import org.voidchat.common.testing.KafkaProbe
import org.voidchat.common.testing.TestInfra
import org.voidchat.common.testing.eventually
import org.voidchat.proto.canary.v1.CanaryEvent
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ConcurrentLinkedQueue
import kotlin.test.assertEquals
import kotlin.test.assertNull
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.seconds

/**
 * A consumer that dies after its effect committed and before the record's offset did. Its handler applies each ping
 * through ProcessedEvents.once and then, when the test says so, throws, as a process killed at that moment would
 * stop. The retry backoff is a minute, so the record comes back from a restarted container, not a retry.
 */
@SpringBootTest(
    classes = [ConsumerTestApplication::class, CrashRecoveryTest.Handlers::class],
    properties = [
        CONSUMER_TEST_MIGRATIONS,
        NO_OUTBOX_RELAY,
        "spring.application.name=$CRASH_GROUP",
        "voidchat.kafka.consumer.retry.initial-interval=1m",
        "voidchat.kafka.consumer.retry.max-interval=1m",
    ],
)
class CrashRecoveryTest
    @Autowired
    constructor(
        private val consumers: EventConsumers,
        private val crashes: Crashes,
        private val db: DatabaseClient,
    ) {
        @Test
        fun `a crash between the effect and the acknowledgement redelivers the record and the effect stays single`() =
            runBlocking<Unit> {
                KafkaProbe().use { probe ->
                    crashes.arm(1)

                    probe.sendAcknowledged(TOPIC, ping(1).toByteArray())

                    assertTrue(eventually(30.seconds) { crashes.crashed(1) }, "The handler did not get to its crash")
                    assertEquals(1L, db.effects(1), "The effect should have committed before the crash")
                    val container = checkNotNull(consumers.container(TOPIC))
                    container.stop()
                    assertNull(committedOffset(CRASH_GROUP, TOPIC), "The crashed record's offset was committed")

                    container.start()

                    assertTrue(
                        eventually(30.seconds) { committedOffset(CRASH_GROUP, TOPIC) == 1L },
                        "The redelivered record was not committed",
                    )
                    assertEquals(2, crashes.deliveries(1), "Expected the record once before the crash and once after the restart")
                    assertEquals(1L, db.effects(1), "The redelivery applied the effect again")
                }
            }

        /** Pings whose handler should crash once after its effect, and what it saw. */
        class Crashes {
            private val armed = ConcurrentHashMap.newKeySet<Long>()
            private val crashed = ConcurrentHashMap.newKeySet<Long>()
            private val deliveries = ConcurrentLinkedQueue<Long>()

            fun arm(id: Long) {
                armed.add(id)
            }

            fun delivered(id: Long) {
                deliveries.add(id)
            }

            /** Throws, once, if [id] is armed. */
            fun crashIfArmed(id: Long) {
                if (armed.remove(id)) {
                    crashed.add(id)
                    throw Crash(id)
                }
            }

            fun crashed(id: Long): Boolean = id in crashed

            fun deliveries(id: Long): Int = deliveries.count { it == id }
        }

        private class Crash(
            id: Long,
        ) : RuntimeException("Crashed after applying ping $id")

        @TestConfiguration(proxyBeanMethods = false)
        class Handlers {
            @Bean
            fun crashes(): Crashes = Crashes()

            @Bean
            fun crashingPings(
                processed: ProcessedEvents,
                db: DatabaseClient,
                crashes: Crashes,
            ): EventHandler<CanaryEvent> =
                EventHandler(TOPIC, CanaryEvent.parser()) { event ->
                    val id = event.value.pinged.id
                    crashes.delivered(id)
                    val applied: Either<Rejected, Unit> = processed.once(event.eventId) { db.insertEffect(event.eventId, id) }
                    applied.onRight { crashes.crashIfArmed(id) }
                }
        }

        companion object {
            val TOPIC = newTopic("crash")

            @JvmStatic
            @DynamicPropertySource
            fun infra(registry: DynamicPropertyRegistry) = TestInfra.register(registry, database = "consumer_crash")
        }
    }

private const val CRASH_GROUP = "crash-test"
