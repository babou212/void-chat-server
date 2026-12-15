package org.voidchat.common.testing

import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.voidchat.common.events.EventHeaders
import java.time.Clock
import java.util.UUID
import java.util.concurrent.TimeUnit
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds

/**
 * The duplicate-delivery test every Kafka consumer has (README, definition of done): the same event, under the same
 * event id, delivered twice, has one effect. Extend it from the consumer's integration test, a `@SpringBootTest` of
 * the service whose handler reads [topic], and say what an event and its effect are:
 *
 * ```
 * @SpringBootTest(properties = ["spring.application.name=search"])
 * class MessageIndexingDuplicateDeliveryTest
 *     @Autowired
 *     constructor(private val db: DatabaseClient) : DuplicateDeliveryTest() {
 *         override val topic = Topics.MESSAGE_EVENTS
 *
 *         override fun event(n: Int): ByteArray = messageEvent { created = messageCreated { id = n.toLong() } }.toByteArray()
 *
 *         override suspend fun effects(n: Int): Long = db.countIndexed(messageId = n.toLong())
 *
 *         companion object {
 *             @JvmStatic
 *             @DynamicPropertySource
 *             fun infra(registry: DynamicPropertyRegistry) {
 *                 TestInfra.register(registry, database = "search_duplicates")
 *                 // Auto-creation is off: the topic must exist before the consumer starts.
 *                 KafkaProbe().use { it.createTopic(Topics.MESSAGE_EVENTS) }
 *             }
 *         }
 *     }
 * ```
 *
 * The test sends event 1 twice with one event id, then event 2 with another, all under [key], so on one partition
 * and in that order. Once event 2 has had its effect, both deliveries of event 1 have been handled, and event 1 must
 * have had exactly one.
 */
abstract class DuplicateDeliveryTest {
    /** The topic the consumer under test reads. */
    protected abstract val topic: String

    /** The record value of event [n] (1 or 2): the topic's wrapper message, serialized. The two must differ. */
    protected abstract fun event(n: Int): ByteArray

    /** How many times event [n]'s effect has happened: rows written, messages sent, calls made. */
    protected abstract suspend fun effects(n: Int): Long

    /** The key of every record the test sends. */
    protected open val key: ByteArray? = "duplicate-delivery".encodeToByteArray()

    /** How long the consumer has to apply the events. */
    protected open val timeout: Duration = 30.seconds

    /** Gives the records' occurred-at header. */
    protected open val clock: Clock = Clock.systemUTC()

    @Test
    fun `the same event delivered twice produces one effect`() =
        runBlocking<Unit> {
            KafkaProbe().use { probe ->
                val duplicated = UUID.randomUUID()
                listOf(1 to duplicated, 1 to duplicated, 2 to UUID.randomUUID()).forEach { (n, eventId) ->
                    probe.send(topic, event(n), key, headers = headers(eventId)).get(SEND_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                }

                assertTrue(eventually(timeout) { effects(2) == 1L }, "Event 2, sent after the duplicate, had no effect within $timeout")
                assertEquals(1L, effects(1), "Event 1, delivered twice, should have had one effect")
            }
        }

    private fun headers(eventId: UUID): Map<String, ByteArray> =
        mapOf(
            EventHeaders.EVENT_ID to EventHeaders.encodeEventId(eventId),
            EventHeaders.OCCURRED_AT to EventHeaders.encodeOccurredAt(clock.instant()),
        )

    private companion object {
        const val SEND_TIMEOUT_SECONDS = 10L
    }
}
