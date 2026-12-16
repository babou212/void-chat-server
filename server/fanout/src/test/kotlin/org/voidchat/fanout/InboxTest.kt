package org.voidchat.fanout

import com.google.protobuf.ByteString
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import kotlinx.coroutines.async
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.supervisorScope
import kotlinx.coroutines.yield
import org.apache.kafka.clients.producer.MockProducer
import org.apache.kafka.common.errors.NotEnoughReplicasException
import org.apache.kafka.common.serialization.ByteArraySerializer
import org.voidchat.common.events.Topics
import org.voidchat.common.events.toBytes
import org.voidchat.common.redis.NodeRef
import org.voidchat.proto.gateway.v1.inboxRecord
import org.voidchat.protocol.gateway.DispatchTypes
import java.util.UUID
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNull
import kotlin.test.assertTrue

class InboxTest {
    private val record =
        inboxRecord {
            eventId = ByteString.copyFrom(UUID.randomUUID().toBytes())
            type = DispatchTypes.CANARY_PING
            json = ByteString.copyFromUtf8("{}")
        }

    @Test
    fun `each node gets the record on its slot's partition, without a key`() =
        runBlocking<Unit> {
            val producer = MockProducer<ByteArray?, ByteArray>(true, null, ByteArraySerializer(), ByteArraySerializer())
            val meters = SimpleMeterRegistry()

            Inbox(producer, FanoutTelemetry(meters)).write(record, setOf(NodeRef(3, 1), NodeRef(97, 2)))

            val sent = producer.history()
            assertEquals(setOf(3, 97), sent.map { it.partition() }.toSet())
            assertEquals(2, sent.size)
            assertTrue(sent.all { it.topic() == Topics.GATEWAY_INBOX })
            sent.forEach { assertNull(it.key()) }
            sent.forEach { assertContentEquals(record.toByteArray(), it.value()) }
            assertEquals(2.0, meters.counter(FanoutTelemetry.WRITTEN, "type", DispatchTypes.CANARY_PING).count())
        }

    @Test
    fun `no nodes, no writes`() =
        runBlocking<Unit> {
            val producer = MockProducer<ByteArray?, ByteArray>(true, null, ByteArraySerializer(), ByteArraySerializer())

            Inbox(producer, FanoutTelemetry(SimpleMeterRegistry())).write(record, emptySet())

            assertEquals(emptyList(), producer.history())
        }

    @Test
    fun `a write Kafka does not acknowledge throws, so the event is handled again`() =
        runBlocking<Unit> {
            val producer = MockProducer<ByteArray?, ByteArray>(false, null, ByteArraySerializer(), ByteArraySerializer())
            val meters = SimpleMeterRegistry()
            val inbox = Inbox(producer, FanoutTelemetry(meters))

            supervisorScope {
                val writing = async { inbox.write(record, setOf(NodeRef(5, 1))) }
                // Lets the write send its record and wait for the acknowledgement.
                yield()
                assertTrue(producer.errorNext(NotEnoughReplicasException("not enough in-sync replicas")))

                assertFailsWith<NotEnoughReplicasException> { writing.await() }
            }
            assertEquals(0.0, meters.counter(FanoutTelemetry.WRITTEN, "type", DispatchTypes.CANARY_PING).count())
        }
}
