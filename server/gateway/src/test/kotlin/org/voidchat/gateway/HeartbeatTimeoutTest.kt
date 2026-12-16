package org.voidchat.gateway

import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.test.web.server.LocalServerPort
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.voidchat.protocol.gateway.CloseCode
import org.voidchat.protocol.gateway.DispatchTypes
import org.voidchat.protocol.gateway.Op
import kotlin.test.assertEquals
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds
import kotlin.time.TimeSource

/** AC7, code 4009: heartbeats every second here, so a socket silent for 1.5 s is closed. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class HeartbeatTimeoutTest
    @Autowired
    constructor(
        @param:LocalServerPort private val port: Int,
    ) {
        @Test
        fun `no heartbeat for one and a half intervals closes with 4009, and the session stays resumable`() =
            runBlocking<Unit> {
                val userId = newUserId()
                val ready =
                    connectClient(port).use { client ->
                        val identified = TimeSource.Monotonic.markNow()
                        val ready = client.identify(tokenFor(userId))
                        assertEquals(CloseCode.SESSION_TIMED_OUT.code, client.awaitClose())
                        assertTrue(identified.elapsedNow() >= 1.seconds, "Closed after ${identified.elapsedNow()}, before the timeout")
                        ready
                    }

                connectClient(port).use { client ->
                    client.resume(tokenFor(userId), ready.sessionId, seq = 1)
                    val resumed = client.nextDispatch()
                    assertEquals(DispatchTypes.RESUMED to 2L, resumed.t to resumed.s)
                }
            }

        @Test
        fun `HEARTBEAT is answered with HEARTBEAT_ACK and keeps the socket open`() =
            runBlocking<Unit> {
                connectClient(port).use { client ->
                    client.identify(tokenFor(newUserId()))
                    repeat(BEATS) {
                        delay(500.milliseconds)
                        client.heartbeat()
                        assertEquals(Op.HEARTBEAT_ACK.code, client.nextFrame().op)
                    }
                }
            }

        companion object {
            // Four beats half a second apart outlast the 1.5 s timeout.
            private const val BEATS = 4

            @DynamicPropertySource
            @JvmStatic
            fun infra(registry: DynamicPropertyRegistry) = registerGateway(registry, mapOf("voidchat.gateway.heartbeat-interval" to "1s"))
        }
    }
