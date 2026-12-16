package org.voidchat.gateway

import io.micrometer.core.instrument.MeterRegistry
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.Json
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.web.server.LocalServerPort
import org.voidchat.gateway.node.GatewayNode
import org.voidchat.protocol.Snowflake
import java.util.UUID
import kotlin.test.assertEquals
import kotlin.test.assertNull
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.seconds

/** AC2: delivery of inbox records to a user's sessions, once per event id, and nothing for anyone else. */
class DeliveryTest
    @Autowired
    constructor(
        @param:LocalServerPort private val port: Int,
        private val node: GatewayNode,
        private val meters: MeterRegistry,
    ) : GatewayIntegrationTest() {
        @Test
        fun `an inbox record for the user arrives as DISPATCH with sequence 2`() =
            runBlocking<Unit> {
                val userId = newUserId()
                connectClient(port).use { client ->
                    client.identify(tokenFor(userId))
                    node.sendToInbox(listOf(userRecord(listOf(userId), """{"n":1}""")))

                    val event = client.nextDispatch(DELIVERY_TIMEOUT)
                    assertEquals(2L, event.s)
                    assertEquals(TEST_EVENT, event.t)
                    assertEquals(Json.parseToJsonElement("""{"n":1}"""), event.d)
                }
            }

        @Test
        fun `the same event id twice arrives once`() =
            runBlocking<Unit> {
                val userId = newUserId()
                val repeated = UUID.randomUUID()
                val duplicatesBefore = meters.counter("voidchat.gateway.inbox.duplicates").count()
                connectClient(port).use { client ->
                    client.identify(tokenFor(userId))
                    node.sendToInbox(
                        listOf(
                            userRecord(listOf(userId), """{"n":1}""", eventId = repeated),
                            userRecord(listOf(userId), """{"n":1}""", eventId = repeated),
                            userRecord(listOf(userId), """{"n":2}"""),
                        ),
                    )

                    val first = client.nextDispatch(DELIVERY_TIMEOUT)
                    val second = client.nextDispatch(DELIVERY_TIMEOUT)
                    assertEquals(2L to Json.parseToJsonElement("""{"n":1}"""), first.s to first.d)
                    assertEquals(3L to Json.parseToJsonElement("""{"n":2}"""), second.s to second.d)
                    assertNull(client.nextFrameOrNull(1.seconds), "The repeated record must not arrive again")
                    assertTrue(meters.counter("voidchat.gateway.inbox.duplicates").count() >= duplicatesBefore + 1)
                }
            }

        @Test
        fun `records for another user or for a guild are ignored without harm`() =
            runBlocking<Unit> {
                val userId = newUserId()
                val stranger = newUserId()
                connectClient(port).use { client ->
                    client.identify(tokenFor(userId))
                    node.sendToInbox(
                        listOf(
                            userRecord(listOf(stranger), """{"for":"stranger"}"""),
                            guildRecord(guildId = newUserId(), json = """{"for":"guild"}"""),
                            userRecord(listOf(userId), """{"for":"user"}"""),
                        ),
                    )

                    val event = client.nextDispatch(DELIVERY_TIMEOUT)
                    assertEquals(2L, event.s, "Records for others take no sequence number")
                    assertEquals(Json.parseToJsonElement("""{"for":"user"}"""), event.d)
                    assertTrue(node.state().sessionsOf(Snowflake(stranger)).isEmpty())
                    assertNull(client.nextFrameOrNull(1.seconds))
                }
            }

        @Test
        fun `an unreadable inbox record is counted and skipped`() =
            runBlocking<Unit> {
                val userId = newUserId()
                val unparseableBefore = meters.counter("voidchat.gateway.inbox.unparseable").count()
                connectClient(port).use { client ->
                    client.identify(tokenFor(userId))
                    node.sendToInbox(listOf(byteArrayOf(-1, -1, -1), userRecord(listOf(userId), """{"n":1}""")))

                    assertEquals(2L, client.nextDispatch(DELIVERY_TIMEOUT).s, "The record after it is delivered")
                    assertTrue(meters.counter("voidchat.gateway.inbox.unparseable").count() >= unparseableBefore + 1)
                }
            }

        private companion object {
            val DELIVERY_TIMEOUT = 30.seconds
        }
    }
