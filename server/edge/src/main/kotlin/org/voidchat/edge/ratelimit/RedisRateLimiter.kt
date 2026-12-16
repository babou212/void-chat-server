@file:OptIn(ExperimentalLettuceCoroutinesApi::class)

package org.voidchat.edge.ratelimit

import arrow.core.Either
import arrow.core.getOrElse
import io.lettuce.core.ExperimentalLettuceCoroutinesApi
import io.lettuce.core.RedisCommandTimeoutException
import io.lettuce.core.RedisNoScriptException
import io.lettuce.core.ScriptOutputType
import io.lettuce.core.api.StatefulRedisConnection
import io.lettuce.core.api.coroutines
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import java.security.MessageDigest
import kotlin.time.Duration
import kotlin.time.Duration.Companion.microseconds
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Instant

/**
 * Buckets in Redis, shared by every edge instance: one Lua script (`ratelimit/token-bucket.lua`) reads, refills and
 * takes atomically, on Redis's clock. Takes the state role's connection: a bucket lost to eviction would let a
 * client start over. A command that takes longer than [timeout] fails with [RedisCommandTimeoutException], as a
 * Redis that cannot be reached fails with Lettuce's own exception; [FallbackRateLimiter] catches both.
 *
 * Lettuce completes commands on its I/O thread, and the web filters run unconfined, so the rest of the request would
 * run on that one thread and hold up every other reply. The script's reply is handed to [dispatcher] instead.
 */
class RedisRateLimiter(
    connection: StatefulRedisConnection<String, String>,
    private val timeout: Duration = DEFAULT_TIMEOUT,
    private val dispatcher: CoroutineDispatcher = Dispatchers.Default,
) : RateLimiter {
    private val redis = connection.coroutines()

    override suspend fun take(
        key: String,
        rate: Rate,
    ): Decision = evaluate(key, rate, TAKE).first

    override suspend fun peek(
        key: String,
        rate: Rate,
    ): Decision = evaluate(key, rate, PEEK).first

    /** Runs the script on bucket [key]; [cost] 1 takes a token, 0 looks. Returns the decision and Redis's time. */
    internal suspend fun evaluate(
        key: String,
        rate: Rate,
        cost: Int,
    ): Pair<Decision, Instant> {
        val arguments = arrayOf(rate.limit.toString(), rate.window.inWholeMicroseconds.toString(), cost.toString())
        val reply =
            withContext(dispatcher) { withTimeoutOrNull(timeout) { run(key, arguments) } }
                ?: throw RedisCommandTimeoutException("The rate-limit script took more than $timeout")
        return decisionOf(reply, rate)
    }

    /** EVALSHA, and EVAL when Redis does not have the script yet (after a restart or SCRIPT FLUSH). */
    private suspend fun run(
        key: String,
        arguments: Array<String>,
    ): List<Long> {
        val reply =
            Either
                .catchOrThrow<RedisNoScriptException, List<Long>?> {
                    redis.evalsha(
                        SCRIPT_SHA,
                        ScriptOutputType.MULTI,
                        arrayOf(key),
                        *arguments,
                    )
                }.getOrElse { redis.eval(SCRIPT, ScriptOutputType.MULTI, arrayOf(key), *arguments) }
        return checkNotNull(reply) { "The rate-limit script returned nothing" }
    }

    companion object {
        /** How long edge waits for Redis before deciding in memory. */
        val DEFAULT_TIMEOUT: Duration = 100.milliseconds

        private const val TAKE = 1
        private const val PEEK = 0

        private val SCRIPT: String =
            checkNotNull(
                RedisRateLimiter::class.java.getResource("/ratelimit/token-bucket.lua"),
            ) { "ratelimit/token-bucket.lua is missing" }
                .readText()

        private val SCRIPT_SHA: String =
            MessageDigest.getInstance("SHA-1").digest(SCRIPT.encodeToByteArray()).joinToString("") { "%02x".format(it) }
    }
}

/** The script's reply `{allowed, remaining, resetMicros, retryMicros, nowMicros}` as a [Decision] and Redis's time. Pure. */
internal fun decisionOf(
    reply: List<Long>,
    rate: Rate,
): Pair<Decision, Instant> {
    check(reply.size == REPLY_SIZE) { "The rate-limit script returned $reply" }
    val (allowed, remaining, reset, retry, now) = reply
    val decision = Decision(allowed == 1L, rate.limit, remaining.toInt(), reset.microseconds, retry.microseconds)
    return decision to Instant.fromEpochSeconds(now / MICROS_PER_SECOND, (now % MICROS_PER_SECOND) * NANOS_PER_MICRO)
}

private const val REPLY_SIZE = 5
private const val MICROS_PER_SECOND = 1_000_000L
private const val NANOS_PER_MICRO = 1_000L
