package org.voidchat.common.redis

import org.voidchat.protocol.Snowflake

/**
 * Key names of the gateway routing registry, on the [RedisRole.STATE] instance. The route and open sets hold
 * [NodeRef.member] entries.
 */
object RegistryKeys {
    /** A counter: each slot claim takes its next value as the claim's epoch. */
    const val GATEWAY_EPOCH: String = "gw:epoch"

    /** The lease on gateway inbox slot [slot]. */
    fun gatewaySlot(slot: Int): String {
        require(slot >= 0) { "slot must not be negative, was $slot" }
        return "gw:slot:$slot"
    }

    /** The nodes with a session of user [userId]. */
    fun userRoute(userId: Snowflake): String = "route:u:${userId.value}"

    /** The nodes with a session in guild [guildId]. */
    fun guildRoute(guildId: Snowflake): String = "route:g:${guildId.value}"

    /** The nodes with a session that has guild [guildId] open. */
    fun openGuild(guildId: Snowflake): String = "open:g:${guildId.value}"
}
