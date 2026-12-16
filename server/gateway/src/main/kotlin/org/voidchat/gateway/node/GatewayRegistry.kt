@file:OptIn(ExperimentalLettuceCoroutinesApi::class)

package org.voidchat.gateway.node

import arrow.core.Either
import arrow.core.raise.either
import arrow.core.raise.ensureNotNull
import io.lettuce.core.ExperimentalLettuceCoroutinesApi
import io.lettuce.core.api.StatefulRedisConnection
import io.lettuce.core.api.coroutines
import kotlinx.coroutines.withTimeoutOrNull
import org.voidchat.common.redis.NodeRef
import org.voidchat.common.redis.RegistryKeys
import org.voidchat.protocol.Snowflake
import kotlin.time.Duration

/** Redis did not answer a registry call: [what] the node asked for, and how it went wrong. */
sealed interface RegistryUnavailable {
    val what: String

    /** The call failed, as when the connection is down. */
    data class Failed(
        override val what: String,
        val cause: Throwable,
    ) : RegistryUnavailable

    /** No answer came within [timeout]. */
    data class NoAnswer(
        override val what: String,
        val timeout: Duration,
    ) : RegistryUnavailable
}

/**
 * The node's writes to the routing registry on the state Redis: epochs for slot claims and its entries in users'
 * route sets. Each call gives up after [timeout], so an unresponsive Redis cannot stall its caller, and says why when
 * Redis did not answer.
 */
class GatewayRegistry(
    connection: StatefulRedisConnection<String, String>,
    private val timeout: Duration,
) {
    private val redis = connection.coroutines()

    /** The next epoch (`INCR gw:epoch`). */
    suspend fun nextEpoch(): Either<RegistryUnavailable, Long> = call("take an epoch") { redis.incr(RegistryKeys.GATEWAY_EPOCH) }

    /** Adds [node] to user [userId]'s route set; right once Redis confirmed it. */
    suspend fun addRoute(
        userId: Snowflake,
        node: NodeRef,
    ): Either<RegistryUnavailable, Unit> = call("add a route entry") { redis.sadd(RegistryKeys.userRoute(userId), node.member()) }.map { }

    /** Removes [node] from user [userId]'s route set; right once Redis confirmed it. */
    suspend fun removeRoute(
        userId: Snowflake,
        node: NodeRef,
    ): Either<RegistryUnavailable, Unit> =
        call("remove a route entry") { redis.srem(RegistryKeys.userRoute(userId), node.member()) }.map { }

    /** The answer to [command], which does [what], or why there is none within [timeout]. */
    private suspend fun <A : Any> call(
        what: String,
        command: suspend () -> A?,
    ): Either<RegistryUnavailable, A> =
        either {
            val answer =
                Either
                    .catch { withTimeoutOrNull(timeout) { command() } }
                    .mapLeft { failure -> RegistryUnavailable.Failed(what, failure) }
                    .bind()
            ensureNotNull(answer) { RegistryUnavailable.NoAnswer(what, timeout) }
        }
}
