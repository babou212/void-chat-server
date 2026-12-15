package org.voidchat.common.redis

import org.springframework.boot.context.properties.ConfigurationProperties

/**
 * Where each [RedisRole] connects: `voidchat.redis.cache.url` and `voidchat.redis.state.url`, as Redis URIs
 * (`redis://host:6379`, `rediss://` for TLS; a password, database or timeout go in the URI). A role without a URL
 * gets no beans, so a service configures only the roles it uses.
 */
@ConfigurationProperties("voidchat.redis")
data class RedisRoleProperties(
    val cache: Endpoint?,
    val state: Endpoint?,
) {
    data class Endpoint(
        val url: String,
    )

    /** The URL configured for [role], or null when it has none. */
    fun urlOf(role: RedisRole): String? =
        when (role) {
            RedisRole.CACHE -> cache
            RedisRole.STATE -> state
        }?.url
}
