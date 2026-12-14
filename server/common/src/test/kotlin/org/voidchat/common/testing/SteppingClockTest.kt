package org.voidchat.common.testing

import java.time.Instant
import java.time.ZoneId
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds

class SteppingClockTest {
    private val start = Instant.parse("2026-12-14T00:00:00Z")

    @Test
    fun `stands still until advanced`() {
        val clock = SteppingClock(start)

        assertEquals(listOf(start, start), listOf(clock.instant(), clock.instant()))
        assertEquals(start.plusSeconds(5), clock.advance(5.seconds))
        assertEquals(start.plusSeconds(5), clock.instant())
    }

    @Test
    fun `moves by its step after every read`() {
        val clock = SteppingClock(start, step = 10.milliseconds)

        assertEquals(listOf(0L, 10L, 20L), List(3) { clock.millis() - start.toEpochMilli() })
        assertEquals(start.plusMillis(30), clock.peek())
    }

    @Test
    fun `a clock in another zone shares the same time`() {
        val clock = SteppingClock(start)
        val paris = clock.withZone(ZoneId.of("Europe/Paris"))

        clock.advance(1.seconds)

        assertEquals(start.plusSeconds(1), paris.instant())
        assertEquals(ZoneId.of("Europe/Paris"), paris.zone)
    }
}
