package org.voidchat.fanout

import io.lettuce.core.api.StatefulRedisConnection
import io.micrometer.core.instrument.MeterRegistry
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.context.ApplicationContext
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.voidchat.common.events.EventHeaders
import org.voidchat.common.events.Topics
import org.voidchat.common.ids.SnowflakeGenerator
import org.voidchat.common.ids.WorkerIdLease
import org.voidchat.common.kafka.ConsumerTelemetry
import org.voidchat.common.kafka.RejectedRecordException
import org.voidchat.common.kafka.UndecodableRecordException
import org.voidchat.common.redis.NodeRef
import org.voidchat.common.redis.Redis
import org.voidchat.common.redis.RedisRole
import org.voidchat.common.redis.RegistryKeys
import org.voidchat.common.testing.DuplicateDeliveryTest
import org.voidchat.common.testing.KafkaProbe
import org.voidchat.common.testing.ProbeRecord
import org.voidchat.common.testing.TestInfra
import org.voidchat.common.testing.eventually
import org.voidchat.common.testing.whilePaused
import org.voidchat.proto.canary.v1.CanaryEvent
import org.voidchat.proto.gateway.v1.Kind
import org.voidchat.protocol.ProtocolJson
import org.voidchat.protocol.canary.CanaryPingDto
import org.voidchat.protocol.gateway.DispatchTypes
import org.voidchat.protocol.mappers.toDto
import java.util.UUID
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.seconds

/**
 * fanout as it runs, against the shared Kafka and Redis: canary events in, gateway inbox records out, with the routing
 * registry seeded straight into Redis. Each test uses users and slots of its own. This is the module's only Spring
 * context, so one consumer in group `fanout` handles every event the tests send.
 *
 * It is also fanout's duplicate-delivery test (the template's test, inherited). fanout has no database: by the spec,
 * the gateway node drops an event id it has already delivered, so fanout's effect is the set of distinct (node, event
 * id) deliveries. The same event delivered twice under one event id writes two records with that same id, one
 * delivery. Counting distinct pairs catches a repeat written under a new event id, but not a record written twice:
 * the real proof that a repeated event has one effect is gateway's DeliveryTest (the same event id twice arrives
 * once) together with the end-to-end duplicate case in SpineDeliveryTest (a canary event delivered twice under one
 * event id reaches the client once).
 */
@SpringBootTest(
    properties = [
        "voidchat.kafka.consumer.retry.initial-interval=100ms",
        "voidchat.kafka.consumer.retry.max-interval=1s",
    ],
)
class CanaryFanoutTest
    @Autowired
    constructor(
        @Redis(RedisRole.STATE) connection: StatefulRedisConnection<String, String>,
        private val meters: MeterRegistry,
        private val context: ApplicationContext,
    ) : DuplicateDeliveryTest() {
        private val redis = connection.sync()

        /** The sentinel user's and the duplicate-delivery test's sessions, each on a node of its own. */
        @BeforeEach
        fun routes() {
            listOf(SENTINEL_USER to SENTINEL_NODE, DUPLICATE_USER to DUPLICATE_NODE).forEach { (user, node) ->
                redis.holdSlot(node)
                redis.addRoute(user, node.member())
            }
        }

        @Test
        fun `with a route present, one record lands on that node's partition with the type, kind, audience, event id and JSON`() =
            runBlocking<Unit> {
                val node = NodeRef(slot = 11, epoch = 3)
                redis.holdSlot(node)
                redis.addRoute(1101, node.member())
                val event = ping(id = 4_194_305, author = 1101)
                val eventId = UUID.randomUUID()
                val writtenBefore = written()

                KafkaProbe().use { probe ->
                    probe.sendCanary(event.toByteArray(), eventId, "route-present".encodeToByteArray())
                    assertTrue(eventually(TIMEOUT) { deliveriesOf(eventId).isNotEmpty() }, "Nothing was delivered within $TIMEOUT")
                    probe.flush("route-present".encodeToByteArray())
                }

                val delivery = deliveriesOf(eventId).single()
                assertEquals(node.slot, delivery.partition)
                assertEquals(DispatchTypes.CANARY_PING, delivery.record.type)
                assertEquals(Kind.KIND_STATE, delivery.record.kind)
                assertEquals(listOf(1101L), delivery.record.audience.users.userIdsList)
                assertEquals(eventId, delivery.eventId)
                assertEquals(
                    ProtocolJson.encodeToString(CanaryPingDto.serializer(), event.pinged.toDto()),
                    delivery.record.json.toStringUtf8(),
                )
                // Its record and the sentinel's.
                assertTrue(eventually(5.seconds) { written() == writtenBefore + 2 }, "Written: ${written() - writtenBefore}")
            }

        @Test
        fun `a stale route member is removed and nothing is written to its partition`() =
            runBlocking<Unit> {
                val live = NodeRef(slot = 21, epoch = 5)
                // Slot 22 was claimed again under epoch 5, so its entry under epoch 4 is stale; slot 23 has no lease.
                val reclaimed = NodeRef(slot = 22, epoch = 4)
                val lapsed = NodeRef(slot = 23, epoch = 1)
                redis.holdSlot(live)
                redis.set(RegistryKeys.gatewaySlot(reclaimed.slot), "5")
                redis.del(RegistryKeys.gatewaySlot(lapsed.slot))
                redis.addRoute(2101, live.member(), reclaimed.member(), lapsed.member(), "not a node")
                val eventId = UUID.randomUUID()
                val removedBefore = staleRemoved()

                KafkaProbe().use { probe ->
                    probe.sendCanary(ping(id = 2_001, author = 2101).toByteArray(), eventId, "stale".encodeToByteArray())
                    // The stale members are removed before anything is written.
                    assertTrue(eventually(TIMEOUT) { deliveriesOf(eventId).isNotEmpty() }, "Nothing was delivered within $TIMEOUT")
                    probe.flush("stale".encodeToByteArray())
                }

                assertEquals(setOf(live.member()), redis.route(2101))
                assertEquals(listOf(live.slot), deliveriesOf(eventId).map { it.partition })
                assertEquals(emptyList(), deliveries(setOf(reclaimed.slot, lapsed.slot)).filter { it.eventId == eventId })
                assertEquals(removedBefore + 3, staleRemoved())
            }

        @Test
        fun `with no route nothing is written, and later events still flow`() =
            runBlocking<Unit> {
                val routed = NodeRef(slot = 31, epoch = 2)
                redis.holdSlot(routed)
                redis.addRoute(3102, routed.member())
                val unrouted = UUID.randomUUID()
                val later = UUID.randomUUID()
                val key = "no-route".encodeToByteArray()

                KafkaProbe().use { probe ->
                    probe.sendCanary(ping(id = 3_001, author = 3101).toByteArray(), unrouted, key)
                    probe.sendCanary(ping(id = 3_002, author = 3102).toByteArray(), later, key)

                    // Both are on one partition, so once the later one is delivered the first has been handled.
                    assertTrue(
                        eventually(TIMEOUT) { deliveriesOf(later).isNotEmpty() },
                        "The later event was not delivered within $TIMEOUT",
                    )
                }

                assertEquals(emptyList(), deliveriesOf(unrouted))
                assertEquals(emptySet(), redis.route(3101))
                assertEquals(listOf(routed.slot), deliveriesOf(later).map { it.partition })
            }

        @Test
        fun `a user with sessions on two nodes gets one record on each partition`() =
            runBlocking<Unit> {
                val first = NodeRef(slot = 41, epoch = 2)
                val second = NodeRef(slot = 42, epoch = 9)
                redis.holdSlot(first)
                redis.holdSlot(second)
                redis.addRoute(4101, first.member(), second.member())
                val eventId = UUID.randomUUID()

                KafkaProbe().use { probe ->
                    probe.sendCanary(ping(id = 4_001, author = 4101).toByteArray(), eventId, "two-nodes".encodeToByteArray())
                    probe.flush("two-nodes".encodeToByteArray())
                }

                val delivered = deliveriesOf(eventId)
                assertEquals(listOf(first.slot, second.slot), delivered.map { it.partition }.sorted())
                assertEquals(1, delivered.map { it.record }.distinct().size, "Both nodes should get the same record")
            }

        @Test
        fun `with Redis paused nothing is written, and once it resumes exactly one record is`() =
            runBlocking<Unit> {
                val node = NodeRef(slot = 51, epoch = 4)
                redis.holdSlot(node)
                redis.addRoute(5101, node.member())
                val eventId = UUID.randomUUID()
                val key = "redis-paused".encodeToByteArray()
                val retriedBefore = retried()

                KafkaProbe().use { probe ->
                    whilePaused(TestInfra.redis) {
                        probe.sendCanary(ping(id = 5_001, author = 5101).toByteArray(), eventId, key)
                        // Each attempt times out after a second, and is retried.
                        delay(4.seconds)
                        assertEquals(emptyList(), deliveriesOf(eventId), "Nothing may be written while the registry cannot be read")
                    }

                    assertTrue(eventually(TIMEOUT) { deliveriesOf(eventId).isNotEmpty() }, "Nothing was delivered after Redis resumed")
                    probe.flush(key)
                }

                assertEquals(listOf(node.slot), deliveriesOf(eventId).map { it.partition })
                assertTrue(retried() > retriedBefore, "The event should have been retried while Redis was paused")
            }

        @Test
        fun `fanout makes no ids, so it takes no worker number`() {
            assertEquals(
                emptyList(),
                listOf(WorkerIdLease::class.java, SnowflakeGenerator::class.java).flatMap { context.getBeanNamesForType(it).toList() },
            )
        }

        @Test
        fun `unparseable input lands in the dead-letter topic`() =
            runBlocking<Unit> {
                // 'g' (0x67) reads as a protobuf tag with wire type 7, which does not exist.
                val garbage = "garbage ${UUID.randomUUID()}".encodeToByteArray()
                val key = "unparseable".encodeToByteArray()

                KafkaProbe().use { probe ->
                    probe.sendCanary(garbage, UUID.randomUUID(), key)
                    probe.flush(key)
                }

                val dead = deadLetters().filter { it.value().contentEquals(garbage) }
                assertEquals(1, dead.size)
                assertEquals(UndecodableRecordException::class.qualifiedName, dead.single().header(EXCEPTION_CLASS))
                assertEquals(Topics.CANARY_EVENTS, dead.single().header(ORIGINAL_TOPIC))
            }

        @Test
        fun `an event with nothing set is rejected to the dead-letter topic`() =
            runBlocking<Unit> {
                val eventId = UUID.randomUUID()
                val key = "nothing-set".encodeToByteArray()

                KafkaProbe().use { probe ->
                    probe.sendCanary(CanaryEvent.getDefaultInstance().toByteArray(), eventId, key)
                    probe.flush(key)
                }

                val dead = deadLetters().filter { it.header(EventHeaders.EVENT_ID) == eventId.toString() }
                assertEquals(1, dead.size)
                assertEquals(RejectedRecordException::class.qualifiedName, dead.single().header(EXCEPTION_CLASS))
                assertContentEquals(ByteArray(0), dead.single().value())
            }

        override val topic: String = Topics.CANARY_EVENTS

        override fun event(n: Int): ByteArray = ping(id = DUPLICATE_PINGS + n, author = DUPLICATE_USER).toByteArray()

        /** The distinct (node, event id) deliveries of ping [n]: what reaches clients once gateway drops repeated ids. */
        override suspend fun effects(n: Int): Long =
            deliveries(setOf(DUPLICATE_NODE.slot))
                .filter { it.ping().id.value == DUPLICATE_PINGS + n }
                .map { it.partition to it.eventId }
                .distinct()
                .size
                .toLong()

        /**
         * Sends a ping by the sentinel user under [key], so on the canary.events partition of everything sent before it
         * under [key], and waits until it is delivered: by then everything before it there has been handled.
         */
        private suspend fun KafkaProbe.flush(key: ByteArray) {
            val eventId = UUID.randomUUID()
            sendCanary(ping(id = SENTINEL_PING, author = SENTINEL_USER).toByteArray(), eventId, key)
            assertTrue(eventually(TIMEOUT) { deliveriesOf(eventId).isNotEmpty() }, "The sentinel was not delivered within $TIMEOUT")
        }

        private fun written(): Double =
            meters
                .find(FanoutTelemetry.WRITTEN)
                .tag("type", DispatchTypes.CANARY_PING)
                .counter()
                ?.count() ?: 0.0

        private fun staleRemoved(): Double = meters.find(FanoutTelemetry.STALE_REMOVED).counter()?.count() ?: 0.0

        private fun retried(): Double =
            meters
                .find(ConsumerTelemetry.RETRIED)
                .tag("topic", Topics.CANARY_EVENTS)
                .counter()
                ?.count() ?: 0.0

        private fun deadLetters(): List<ProbeRecord> = readToEnd(DEAD_LETTER_TOPIC)

        private fun ProbeRecord.header(name: String): String? = headers().lastHeader(name)?.value()?.decodeToString()

        companion object {
            private val TIMEOUT = 30.seconds

            /** fanout's dead-letter topic for canary.events: `<topic>.<consumer group>.dlq`. */
            private const val DEAD_LETTER_TOPIC = "canary.events.fanout.dlq"
            private const val EXCEPTION_CLASS = "kafka_dlt-exception-fqcn"
            private const val ORIGINAL_TOPIC = "kafka_dlt-original-topic"

            /** Has a session on a node of its own, so a ping of theirs shows when everything before it has been handled. */
            private const val SENTINEL_USER = 9001L
            private val SENTINEL_NODE = NodeRef(slot = 120, epoch = 1)
            private const val SENTINEL_PING = 9_001_000L

            private const val DUPLICATE_USER = 7101L
            private val DUPLICATE_NODE = NodeRef(slot = 71, epoch = 1)
            private const val DUPLICATE_PINGS = 7_001_000L

            @JvmStatic
            @DynamicPropertySource
            fun infra(registry: DynamicPropertyRegistry) {
                fanoutTestProperties().forEach { (name, value) -> registry.add(name) { value } }
                // Auto-creation is off: the topic must exist before the consumer starts. fanout declares gateway.inbox itself.
                KafkaProbe().use { it.createTopicIfMissing(Topics.CANARY_EVENTS, CANARY_PARTITIONS) }
            }
        }
    }
