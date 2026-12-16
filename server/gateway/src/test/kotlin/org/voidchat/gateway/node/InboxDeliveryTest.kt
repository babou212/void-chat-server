package org.voidchat.gateway.node

import arrow.core.left
import arrow.core.right
import com.google.protobuf.ByteString
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.common.serialization.ByteArrayDeserializer
import org.junit.jupiter.api.Test
import org.voidchat.common.events.EventIdError
import org.voidchat.common.events.toBytes
import org.voidchat.proto.gateway.v1.Audience
import org.voidchat.proto.gateway.v1.InboxRecord
import org.voidchat.protocol.Snowflake
import java.util.UUID
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertIs
import kotlin.test.assertNull

class InboxDeliveryTest {
    private val eventId = UUID.randomUUID()

    private fun record(audience: Audience = users(7, 8)): InboxRecord.Builder =
        InboxRecord
            .newBuilder()
            .setEventId(ByteString.copyFrom(eventId.toBytes()))
            .setType("MESSAGE_CREATE")
            .setJson(ByteString.copyFromUtf8("""{"content":"héllo"}"""))
            .setAudience(audience)

    private fun users(vararg ids: Long) = Audience.newBuilder().setUsers(Audience.Users.newBuilder().addAllUserIds(ids.toList())).build()

    @Test
    fun `a record for users is delivered to those users, its JSON decoded from UTF-8`() {
        val delivery = inboxDeliveryOf(record().build().toByteArray())

        assertEquals(
            InboxDelivery(
                eventId,
                "MESSAGE_CREATE",
                """{"content":"héllo"}""",
                Recipients.Users(listOf(Snowflake(7), Snowflake(8))),
            ).right(),
            delivery,
        )
    }

    @Test
    fun `a record's traceparent header comes with its delivery, unless it does not parse`() {
        val bytes = record().build().toByteArray()
        val traceParent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"

        assertEquals(traceParent, inboxDeliveryOf(bytes, traceParent).getOrNull()?.traceParent)
        assertNull(inboxDeliveryOf(bytes, "00-not-a-traceparent-01").getOrNull()?.traceParent)
        assertNull(inboxDeliveryOf(bytes).getOrNull()?.traceParent)
    }

    @Test
    fun `a record for a guild, a channel or nobody is for other recipients`() {
        val guild = Audience.newBuilder().setGuild(Audience.Guild.newBuilder().setGuildId(3)).build()
        val channel = Audience.newBuilder().setChannel(Audience.Channel.newBuilder().setChannelId(4)).build()

        listOf(guild, channel, Audience.getDefaultInstance()).forEach { audience ->
            assertEquals(Recipients.Other, inboxDeliveryOf(record(audience).build()).getOrNull()?.recipients)
        }
    }

    @Test
    fun `no value, bytes that are not a record, or a record without id, type or JSON, cannot be delivered`() {
        assertEquals(InboxRecordError.NoValue.left(), inboxDeliveryOf(null))
        assertIs<InboxRecordError.NotInboxRecord>(inboxDeliveryOf(byteArrayOf(-1, -1, -1)).leftOrNull())
        assertEquals(
            InboxRecordError.BadEventId(EventIdError.WrongLength(0)).left(),
            inboxDeliveryOf(record().clearEventId().build()),
        )
        assertEquals(InboxRecordError.MissingType.left(), inboxDeliveryOf(record().clearType().build()))
        assertEquals(InboxRecordError.MissingJson.left(), inboxDeliveryOf(record().clearJson().build()))
    }

    @Test
    fun `the inbox consumer joins no group, commits nothing and reads bytes`() {
        val base =
            mapOf<String, Any>(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG to "kafka:9092",
                ConsumerConfig.GROUP_ID_CONFIG to "gateway",
                ConsumerConfig.GROUP_INSTANCE_ID_CONFIG to "gateway-1",
            )

        val config = inboxConsumerConfig(base)

        assertEquals("kafka:9092", config[ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG])
        assertFalse(ConsumerConfig.GROUP_ID_CONFIG in config)
        assertFalse(ConsumerConfig.GROUP_INSTANCE_ID_CONFIG in config)
        assertEquals(false, config[ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG])
        assertEquals("latest", config[ConsumerConfig.AUTO_OFFSET_RESET_CONFIG])
        assertEquals(ByteArrayDeserializer::class.java, config[ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG])
        assertEquals(ByteArrayDeserializer::class.java, config[ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG])
    }
}
