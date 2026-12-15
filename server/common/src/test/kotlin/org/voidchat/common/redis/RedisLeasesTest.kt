package org.voidchat.common.redis

import io.lettuce.core.api.sync.RedisCommands
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Test
import org.voidchat.common.testing.TestInfra
import org.voidchat.common.testing.redisUrl
import java.util.UUID
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.minutes
import kotlin.time.Duration.Companion.seconds

class RedisLeasesTest {
    /** Runs [block] with leases on the shared Redis, a plain connection to look at it, and a key no other test uses. */
    private fun leaseTest(block: suspend (leases: RedisLeases, redis: RedisCommands<String, String>, key: String) -> Unit): Unit =
        withRedis(TestInfra.endpoints.redisUrl()) { connection ->
            runBlocking { block(RedisLeases(connection), connection.sync(), "test:lease:${UUID.randomUUID()}") }
        }

    @Test
    fun `a second acquire with a different token fails`() =
        leaseTest { leases, redis, key ->
            assertTrue(leases.tryAcquire(key, "first", 10.seconds))

            assertFalse(leases.tryAcquire(key, "second", 10.seconds))
            assertEquals("first", redis.get(key))
        }

    @Test
    fun `renew and release with the wrong token fail and leave the lease to its holder`() =
        leaseTest { leases, redis, key ->
            assertTrue(leases.tryAcquire(key, "holder", 5.seconds))

            assertFalse(leases.renew(key, "other", 1.minutes))
            assertFalse(leases.release(key, "other"))
            assertEquals("holder", redis.get(key))
            assertTrue(redis.pttl(key) in 1..5_000, "A renewal with the wrong token must not extend the lease")
        }

    @Test
    fun `the holder renews and releases its lease`() =
        leaseTest { leases, redis, key ->
            assertTrue(leases.tryAcquire(key, "holder", 5.seconds))

            assertTrue(leases.renew(key, "holder", 1.minutes))
            assertTrue(redis.pttl(key) > 5_000)
            assertTrue(leases.release(key, "holder"))
            assertNull(redis.get(key))
            // Once released, it is no longer the holder's to renew or release.
            assertFalse(leases.renew(key, "holder", 1.minutes))
            assertFalse(leases.release(key, "holder"))
        }

    @Test
    fun `an expired lease can be acquired again`() =
        leaseTest { leases, redis, key ->
            assertTrue(leases.tryAcquire(key, "first", 300.milliseconds))
            assertFalse(leases.tryAcquire(key, "second", 10.seconds))

            delay(500.milliseconds)

            assertTrue(leases.tryAcquire(key, "second", 10.seconds))
            assertFalse(leases.renew(key, "first", 10.seconds))
            assertEquals("second", redis.get(key))
        }
}
