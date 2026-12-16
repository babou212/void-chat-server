@file:OptIn(ExperimentalLettuceCoroutinesApi::class)

package org.voidchat.fanout

import io.lettuce.core.ExperimentalLettuceCoroutinesApi
import io.lettuce.core.api.StatefulRedisConnection
import io.lettuce.core.api.coroutines
import kotlinx.coroutines.flow.toSet
import org.slf4j.LoggerFactory
import org.voidchat.common.redis.NodeRef
import org.voidchat.common.redis.RedisRole
import org.voidchat.common.redis.RegistryKeys
import org.voidchat.protocol.Snowflake

/**
 * Looks up gateway nodes in the routing registry, on the [RedisRole.STATE] connection, and removes the stale entries
 * it meets on the way. A node on a slot of [inboxPartitions] or more has no inbox partition: it is skipped, counted
 * and logged, and left in the registry, since its node does hold the slot.
 *
 * A Redis failure (unreachable, or no answer within the command timeout set in the connection's URI) throws as Lettuce
 * throws it, so the event being handled is delivered again: fanout never routes an event on a registry it could not
 * read.
 */
class Router(
    connection: StatefulRedisConnection<String, String>,
    private val inboxPartitions: Int,
    private val telemetry: FanoutTelemetry,
) {
    private val redis = connection.coroutines()

    /**
     * The live nodes with a session of any of [userIds], each once. Reads each user's `route:u:{id}`, then the lease
     * `gw:slot:{slot}` of each distinct slot once, and sorts each user's members with [liveAndStale]. Then it removes
     * each user's stale members from their set and reports the unroutable ones, before returning the live nodes.
     */
    suspend fun nodesForUsers(userIds: Collection<Snowflake>): Set<NodeRef> {
        val routes = userIds.distinct().map(RegistryKeys::userRoute).associateWith { key -> redis.smembers(key).toSet() }
        val slotValues =
            routes.values
                .flatMap(::slotsOf)
                .distinct()
                .associateWith { slot -> redis.get(RegistryKeys.gatewaySlot(slot)) }
        val sorted = routes.mapValues { (_, members) -> liveAndStale(members, slotValues, inboxPartitions) }

        sorted.forEach { (key, members) -> removeStale(key, members.stale) }
        reportUnroutable(sorted.mapValues { (_, members) -> members.unroutable }.filterValues { it.isNotEmpty() })

        return sorted.values.flatMap { it.live }.toSet()
    }

    private suspend fun removeStale(
        key: String,
        stale: Set<String>,
    ) {
        if (stale.isNotEmpty()) {
            telemetry.staleRemoved(redis.srem(key, *stale.toTypedArray()) ?: 0)
        }
    }

    /** Counts and logs the [unroutable] nodes of each route set, by its key. */
    private fun reportUnroutable(unroutable: Map<String, Set<NodeRef>>) {
        if (unroutable.isNotEmpty()) {
            telemetry.unroutable(unroutable.values.sumOf { it.size })
            log.warn(
                "Skipped route members whose slot is beyond the {} inbox partitions: {}",
                inboxPartitions,
                unroutable.mapValues { (_, nodes) -> nodes.map(NodeRef::member) },
            )
        }
    }

    private companion object {
        val log = LoggerFactory.getLogger(Router::class.java)
    }
}
