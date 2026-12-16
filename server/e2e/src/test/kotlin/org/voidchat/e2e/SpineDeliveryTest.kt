package org.voidchat.e2e

import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Test
import org.voidchat.common.testing.KafkaProbe
import org.voidchat.gateway.testing.TestGatewayClient
import org.voidchat.protocol.canary.CanaryPingDto
import org.voidchat.protocol.gateway.DispatchTypes
import java.net.URI
import java.util.UUID
import java.util.concurrent.ThreadLocalRandom
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertTrue
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds
import kotlin.time.TimeSource
import kotlin.time.measureTimedValue

/**
 * The step-0 claims about delivery, through the real processes: a ping posted over REST reaches the socket quickly
 * (AC1), a dropped socket loses nothing on RESUME (AC2), and an event delivered twice reaches the client once.
 */
class SpineDeliveryTest : SpineTest() {
    @Test
    fun `after 5 warm-up pings, each of 20 pings posted over REST arrives on the socket in under 250 ms`() =
        runBlocking<Unit> {
            val token = tokenFor(newUserId())
            connectClient(spine.gatewayA.gatewayUrl).use { client ->
                client.identify(token)
                // The first pings meet the cold paths: new connections, consumer assignments, class loading, the JIT.
                repeat(WARM_UP_PINGS) { n -> client.roundTrip(token, "warm-up $n", WARM_UP_TIMEOUT) }

                val latencies = (1..TIMED_PINGS).map { n -> client.roundTrip(token, "timed $n", DELIVERY_TIMEOUT) }

                val summary = latencies.summary()
                println("Send-to-deliver over $TIMED_PINGS pings: median ${summary.median}, max ${summary.max}; all: $latencies")
                assertTrue(latencies.all { it < LATENCY_BOUND }, "Each ping must arrive in under $LATENCY_BOUND: $latencies")
            }
        }

    @Test
    fun `drop the socket, post 5 pings, resume - all 5 arrive in order, followed by RESUMED`() =
        runBlocking<Unit> {
            val token = tokenFor(newUserId())
            // A second session of the same user on the same node. The node numbers and buffers each ping for the dropped
            // session in the same step that sends it to this one, so once this one has all five, so has the other.
            connectClient(spine.gatewayB.gatewayUrl).use { witness ->
                witness.identify(token)
                val (ready, lastSeq) =
                    connectClient(spine.gatewayB.gatewayUrl).use { client ->
                        client.identify(token).also { client.drop() } to assertNotNull(client.lastSeq)
                    }

                val posted = (1..RESUMED_PINGS).map { n -> http.postPing(spine.canary.url, token, "while away $n") }
                assertEquals(posted.map(CanaryPingDto::id), List(posted.size) { witness.nextPing().id })

                assertEquals(spine.gatewayB.gatewayUrl, URI(ready.resumeUrl), "READY points RESUME back at the node")
                connectClient(URI(ready.resumeUrl)).use { client ->
                    client.resume(token, ready.sessionId, lastSeq)
                    val replayed = List(posted.size) { client.nextDispatch() }
                    assertEquals(posted.map(CanaryPingDto::id), replayed.map { it.ping().id }, "Every ping, in the order posted")
                    assertEquals((lastSeq + 1..lastSeq + posted.size).toList(), replayed.map { it.s })

                    val resumed = client.nextDispatch()
                    assertEquals(DispatchTypes.RESUMED to lastSeq + posted.size + 1, resumed.t to resumed.s)
                }
            }
        }

    @Test
    fun `a canary event delivered twice under one event id reaches the client once`() =
        runBlocking<Unit> {
            val userId = newUserId()
            connectClient(spine.gatewayA.gatewayUrl).use { client ->
                client.identify(tokenFor(userId))
                val duplicated = canaryPing(newPingId(), userId, "sent twice")
                val after = canaryPing(newPingId(), userId, "sent after")
                val eventId = UUID.randomUUID()

                KafkaProbe().use { probe ->
                    listOf(duplicated to eventId, duplicated to eventId, after to UUID.randomUUID())
                        .forEach { (event, id) -> probe.sendCanaryEvent(event, id, userId) }
                }

                // All three are keyed by the user, so they share a partition, and fanout and the node handle them in the
                // order sent: once the third has arrived, both copies of the first have been through. fanout writes both
                // copies to the inbox, since it keeps no record of events; the node drops the second by its event id.
                val received = client.pingsUntil(after.pinged.id)
                assertEquals(listOf(duplicated.pinged.id, after.pinged.id), received.map { it.id.value })
            }
        }

    /** Posts a ping with [text] and reads the socket until it arrives: the time from just before the POST until then. */
    private suspend fun TestGatewayClient.roundTrip(
        token: String,
        text: String,
        timeout: Duration,
    ): Duration {
        val (pings, elapsed) = TimeSource.Monotonic.measureTimedValue { http.postPing(spine.canary.url, token, text) to nextPing(timeout) }
        assertEquals(pings.first.id, pings.second.id, "The ping delivered is the one posted")
        return elapsed
    }

    /** The pings received from now until, and with, the one whose id is [last]. */
    private tailrec suspend fun TestGatewayClient.pingsUntil(
        last: Long,
        received: List<CanaryPingDto> = emptyList(),
    ): List<CanaryPingDto> {
        val ping = nextPing()
        val all = received + ping
        return if (ping.id.value == last) all else pingsUntil(last, all)
    }

    private fun newPingId(): Long = ThreadLocalRandom.current().nextLong(1, Long.MAX_VALUE)

    private companion object {
        const val WARM_UP_PINGS = 5
        const val TIMED_PINGS = 20
        const val RESUMED_PINGS = 5
        val LATENCY_BOUND = 250.milliseconds

        // The first ping may wait for fanout's consumer group to settle and for every connection to open.
        val WARM_UP_TIMEOUT = 60.seconds
    }
}
