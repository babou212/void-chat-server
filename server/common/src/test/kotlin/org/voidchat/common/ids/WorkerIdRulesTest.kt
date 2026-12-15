package org.voidchat.common.ids

import org.junit.jupiter.api.Test
import org.voidchat.protocol.Snowflake
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds

class WorkerIdRulesTest {
    @Test
    fun `tries each number once from the start, wrapping around`() {
        assertEquals(listOf(3, 4, 0, 1, 2), workerCandidates(0..4, start = 3).toList())
        assertEquals(listOf(11, 12, 10), workerCandidates(10..12, start = 11).toList())
        assertEquals(listOf(0), workerCandidates(0..0, start = 0).toList())
    }

    @Test
    fun `covers the whole worker range`() {
        val candidates = workerCandidates(0..Snowflake.MAX_WORKER, start = 777).toList()

        assertEquals(1_024, candidates.size)
        assertEquals((0..Snowflake.MAX_WORKER).toSet(), candidates.toSet())
    }

    @Test
    fun `names the lease of a worker number`() {
        assertEquals("snowflake:worker:42", workerKey(WorkerIdLease.KEY_PREFIX, 42))
    }

    @Test
    fun `rejects settings outside the worker range, renewing no sooner than the lease ends, or with no time to start`() {
        assertFailsWith<IllegalArgumentException> { WorkerIdLease.Settings(workers = 0..1_024) }
        assertFailsWith<IllegalArgumentException> { WorkerIdLease.Settings(workers = IntRange.EMPTY) }
        assertFailsWith<IllegalArgumentException> { WorkerIdLease.Settings(ttl = 10.seconds, renewEvery = 10.seconds) }
        assertFailsWith<IllegalArgumentException> { WorkerIdLease.Settings(startupTimeout = Duration.ZERO) }
        assertFailsWith<IllegalArgumentException> { WorkerIdLease.Settings(takeoverGrace = (-1).seconds) }
        assertFailsWith<IllegalArgumentException> { workerCandidates(0..4, start = 5) }
    }
}
