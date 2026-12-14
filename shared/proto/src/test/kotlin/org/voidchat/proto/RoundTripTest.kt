package org.voidchat.proto

import com.google.protobuf.ByteString
import org.junit.jupiter.api.Test
import org.voidchat.proto.canary.v1.CanaryEvent
import org.voidchat.proto.canary.v1.canaryEvent
import org.voidchat.proto.canary.v1.pinged
import org.voidchat.proto.gateway.v1.Audience
import org.voidchat.proto.gateway.v1.AudienceKt
import org.voidchat.proto.gateway.v1.InboxRecord
import org.voidchat.proto.gateway.v1.Kind
import org.voidchat.proto.gateway.v1.audience
import org.voidchat.proto.gateway.v1.inboxRecord
import org.voidchat.proto.gateway.v1.mentions
import kotlin.test.assertEquals

class RoundTripTest {
    @Test
    fun `an InboxRecord survives a round trip through bytes`() {
        val record =
            inboxRecord {
                eventId = ByteString.copyFrom(ByteArray(16) { it.toByte() })
                type = "MESSAGE_CREATE"
                json = ByteString.copyFromUtf8("""{"id":"1311768467294899695","content":"gg"}""")
                audience =
                    audience {
                        channel =
                            AudienceKt.channel {
                                guildId = 81_384_788_765_712_384L
                                channelId = 81_384_788_765_712_385L
                            }
                    }
                kind = Kind.KIND_ACTIVITY
                mentions =
                    mentions {
                        userIds += listOf(1L, Long.MAX_VALUE)
                        roleIds += 7L
                        everyone = true
                    }
            }

        val parsed = InboxRecord.parseFrom(record.toByteArray())

        assertEquals(record, parsed)
        assertEquals(Audience.ToCase.CHANNEL, parsed.audience.toCase)
        assertEquals(listOf(1L, Long.MAX_VALUE), parsed.mentions.userIdsList)
    }

    @Test
    fun `a CanaryEvent survives a round trip through bytes`() {
        val event =
            canaryEvent {
                pinged =
                    pinged {
                        id = 42L
                        userId = 7L
                        text = "ping"
                    }
            }

        val parsed = CanaryEvent.parseFrom(event.toByteArray())

        assertEquals(event, parsed)
        assertEquals(CanaryEvent.EventCase.PINGED, parsed.eventCase)
    }
}
