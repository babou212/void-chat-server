package org.voidchat.common.testing

import java.time.Clock
import java.time.Instant
import java.time.ZoneId
import java.time.ZoneOffset
import java.util.concurrent.atomic.AtomicReference
import kotlin.time.Duration
import kotlin.time.toJavaDuration

/**
 * A [Clock] for time-dependent tests. It starts at [start] and only moves when told to: by [advance], and by [step]
 * after every read, so successive reads can be made strictly increasing.
 *
 * It is the one deliberately mutable fixture: code under test takes a `Clock` and passes `now` into pure
 * functions, and this is the clock the test moves. Clocks made by [withZone] share its time.
 */
class SteppingClock private constructor(
    private val now: AtomicReference<Instant>,
    private val step: java.time.Duration,
    private val zone: ZoneId,
) : Clock() {
    constructor(
        start: Instant = DEFAULT_START,
        step: Duration = Duration.ZERO,
        zone: ZoneId = ZoneOffset.UTC,
    ) : this(AtomicReference(start), step.toJavaDuration(), zone)

    override fun instant(): Instant = now.getAndUpdate { it + step }

    override fun getZone(): ZoneId = zone

    override fun withZone(zone: ZoneId): Clock = SteppingClock(now, step, zone)

    /** Moves the clock forward by [by] and returns the new time. */
    fun advance(by: Duration): Instant = now.updateAndGet { it + by.toJavaDuration() }

    /** The time the next read will return, without stepping. */
    fun peek(): Instant = now.get()

    companion object {
        val DEFAULT_START: Instant = Instant.parse("2026-01-01T00:00:00Z")
    }
}
