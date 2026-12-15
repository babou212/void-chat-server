package org.voidchat.common.redis

import io.lettuce.core.RedisClient
import io.lettuce.core.api.StatefulRedisConnection
import kotlinx.coroutines.delay
import kotlinx.coroutines.withTimeoutOrNull
import kotlin.test.fail
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds

/** Runs [block] with a connection of its own to the Redis at [url], closed with its client afterwards. */
inline fun <A> withRedis(
    url: String,
    block: (StatefulRedisConnection<String, String>) -> A,
): A = RedisClient.create(url).use { client -> client.connect().use(block) }

/** The first value [probe] gives, polling every 50 ms, or a test failure after [within]. */
suspend fun <A : Any> eventually(
    within: Duration = 10.seconds,
    probe: suspend () -> A?,
): A = withTimeoutOrNull(within) { pollUntilValue(probe) } ?: fail("Still nothing after $within")

private tailrec suspend fun <A : Any> pollUntilValue(probe: suspend () -> A?): A {
    val value = probe()
    if (value != null) return value
    delay(50.milliseconds)
    return pollUntilValue(probe)
}
