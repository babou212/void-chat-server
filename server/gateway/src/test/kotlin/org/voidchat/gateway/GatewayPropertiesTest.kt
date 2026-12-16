package org.voidchat.gateway

import org.junit.jupiter.api.Test
import java.time.Duration
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.time.Duration.Companion.seconds

class GatewayPropertiesTest {
    @Test
    fun `the defaults are the documented ones`() {
        val defaults = GatewayProperties()

        assertEquals(128, defaults.inboxPartitions)
        assertEquals(Duration.ofSeconds(15) to Duration.ofSeconds(5), defaults.leaseTtl to defaults.leaseRenew)
        assertEquals(Duration.ofMillis(41_250), defaults.heartbeatInterval)
        assertEquals(Duration.ofSeconds(90), defaults.resumeWindow)
        assertEquals(512 to 1000, defaults.replayBufferSize to defaults.outboundQueueLimit)
        assertEquals(65_536, defaults.recentEventIds)
        assertEquals(Duration.ofSeconds(30), defaults.writeTimeout)
    }

    @Test
    fun `rejects settings a node cannot run with`() {
        assertFailsWith<IllegalArgumentException> { GatewayProperties(publicUrl = " ") }
        assertFailsWith<IllegalArgumentException> { GatewayProperties(inboxPartitions = 0) }
        assertFailsWith<IllegalArgumentException> {
            GatewayProperties(
                leaseTtl = Duration.ofSeconds(5),
                leaseRenew = Duration.ofSeconds(5),
            )
        }
        assertFailsWith<IllegalArgumentException> { GatewayProperties(heartbeatInterval = Duration.ZERO) }
        assertFailsWith<IllegalArgumentException> { GatewayProperties(resumeWindow = Duration.ZERO) }
        assertFailsWith<IllegalArgumentException> { GatewayProperties(replayBufferSize = 0) }
        assertFailsWith<IllegalArgumentException> { GatewayProperties(replayBufferSize = 512, outboundQueueLimit = 512) }
        assertFailsWith<IllegalArgumentException> { GatewayProperties(recentEventIds = 0) }
        assertFailsWith<IllegalArgumentException> { GatewayProperties(writeTimeout = Duration.ZERO) }
    }

    @Test
    fun `a node gets the lease's time to live less one renewal interval to start serving a slot`() {
        assertEquals(10.seconds, announceTimeout(GatewayProperties()))
        assertEquals(2.seconds, announceTimeout(GatewayProperties(leaseTtl = Duration.ofSeconds(3), leaseRenew = Duration.ofSeconds(1))))
    }

    @Test
    fun `expired sessions are looked for four times a resume window, at least every 5 seconds`() {
        assertEquals(Duration.ofMillis(500), sweepInterval(Duration.ofSeconds(2)))
        assertEquals(Duration.ofSeconds(5), sweepInterval(Duration.ofSeconds(90)))
    }
}
