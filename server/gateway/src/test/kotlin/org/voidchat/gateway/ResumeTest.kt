package org.voidchat.gateway

import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonNull
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.web.server.LocalServerPort
import org.voidchat.common.testing.eventually
import org.voidchat.gateway.connection.CloseReason
import org.voidchat.gateway.node.GatewayNode
import org.voidchat.gateway.session.Link
import org.voidchat.gateway.session.SessionId
import org.voidchat.protocol.gateway.DispatchTypes
import kotlin.test.assertEquals
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.seconds

/** AC3: a dropped socket detaches its session, which keeps buffering, and RESUME replays what it missed. */
class ResumeTest
    @Autowired
    constructor(
        @param:LocalServerPort private val port: Int,
        private val node: GatewayNode,
    ) : GatewayIntegrationTest() {
        @Test
        fun `after a dropped socket, RESUME from 1 replays 2, 3 and 4 in order, then RESUMED as 5`() =
            runBlocking<Unit> {
                val userId = newUserId()
                val ready =
                    connectClient(port).use { client ->
                        client.identify(tokenFor(userId)).also { client.drop() }
                    }
                val sessionId = SessionId(ready.sessionId)
                assertTrue(
                    eventually(10.seconds) { node.state().sessions[sessionId]?.link is Link.Detached },
                    "The drop detaches the session",
                )

                node.sendToInbox((1..3).map { n -> userRecord(listOf(userId), """{"n":$n}""") })
                node.awaitLastSeq(ready.sessionId, 4)

                connectClient(port).use { client ->
                    client.resume(tokenFor(userId), ready.sessionId, seq = 1)
                    val replayed = List(3) { client.nextDispatch() }
                    assertEquals(listOf(2L, 3L, 4L), replayed.map { it.s })
                    assertEquals((1..3).map { n -> Json.parseToJsonElement("""{"n":$n}""") }, replayed.map { it.d })

                    val resumed = client.nextDispatch()
                    assertEquals(DispatchTypes.RESUMED, resumed.t)
                    assertEquals(5L, resumed.s)
                    assertEquals(JsonNull, resumed.d)

                    node.sendToInbox(listOf(userRecord(listOf(userId), """{"n":4}""")))
                    assertEquals(6L, client.nextDispatch(30.seconds).s, "The resumed session is live again")
                }
            }

        @Test
        fun `RESUME of a session still attached elsewhere moves it and closes the old socket`() =
            runBlocking<Unit> {
                val userId = newUserId()
                connectClient(port).use { old ->
                    val ready = old.identify(tokenFor(userId))
                    connectClient(port).use { new ->
                        new.resume(tokenFor(userId), ready.sessionId, seq = 1)
                        val resumed = new.nextDispatch()
                        assertEquals(DispatchTypes.RESUMED to 2L, resumed.t to resumed.s)
                        assertEquals(CloseReason.Moved.code, old.awaitClose())
                    }
                }
            }
    }
