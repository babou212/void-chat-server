@file:OptIn(ExperimentalLettuceCoroutinesApi::class)

package org.voidchat.common.redis

import io.lettuce.core.ExperimentalLettuceCoroutinesApi
import io.lettuce.core.ScriptOutputType
import io.lettuce.core.SetArgs
import io.lettuce.core.api.StatefulRedisConnection
import io.lettuce.core.api.coroutines
import kotlin.time.Duration

/**
 * Leases on Redis: a key held by the token written into it, until its time to live runs out. Leases must survive
 * memory pressure, so this takes the [RedisRole.STATE] connection.
 *
 * Not getting a lease, or no longer holding one, is an ordinary outcome and comes back as `false`. A Redis failure
 * (unreachable, timed out) still throws, as Lettuce does.
 */
class RedisLeases(
    connection: StatefulRedisConnection<String, String>,
) {
    private val redis = connection.coroutines()

    /** Takes [key] for [token] for [ttl] if nobody holds it (`SET key token NX PX ttl`). True when taken. */
    suspend fun tryAcquire(
        key: String,
        token: String,
        ttl: Duration,
    ): Boolean = redis.set(key, token, SetArgs().nx().px(ttl.leaseMillis())) == OK

    /** Extends [key] to [ttl] from now if [token] holds it. True when extended. */
    suspend fun renew(
        key: String,
        token: String,
        ttl: Duration,
    ): Boolean = redis.eval<Long>(RENEW, ScriptOutputType.INTEGER, arrayOf(key), token, ttl.leaseMillis().toString()) == 1L

    /** Deletes [key] if [token] holds it. True when deleted. */
    suspend fun release(
        key: String,
        token: String,
    ): Boolean = redis.eval<Long>(RELEASE, ScriptOutputType.INTEGER, arrayOf(key), token) == 1L

    private companion object {
        const val OK = "OK"

        // Compare and act in one step: Redis runs a script without interleaving other clients' commands.
        const val RENEW =
            "if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('pexpire', KEYS[1], ARGV[2]) else return 0 end"
        const val RELEASE =
            "if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('del', KEYS[1]) else return 0 end"
    }
}

/** [this] in whole milliseconds; a lease shorter than a millisecond is a bug in the caller. */
private fun Duration.leaseMillis(): Long =
    inWholeMilliseconds.also { require(it > 0) { "A lease lasts at least a millisecond, was $this" } }
