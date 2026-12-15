package org.voidchat.common.redis

import org.springframework.beans.factory.annotation.Qualifier

/**
 * What a Redis connection is for. Every use of Redis names its role, so production can give each role its own
 * instance by configuration alone; in development both point at the one instance.
 */
enum class RedisRole {
    /** May evict under memory pressure: everything kept here can be rebuilt from its source. */
    CACHE,

    /** Must not evict: the routing registry, presence, voice state, the read-state buffer, rate limits and leases. */
    STATE,
}

/**
 * Qualifies a Redis client or connection bean by its [RedisRole]:
 * `@Redis(RedisRole.STATE) state: StatefulRedisConnection<String, String>`.
 */
@Qualifier
@Target(AnnotationTarget.FUNCTION, AnnotationTarget.VALUE_PARAMETER, AnnotationTarget.FIELD, AnnotationTarget.CLASS)
@Retention(AnnotationRetention.RUNTIME)
@MustBeDocumented
annotation class Redis(
    val value: RedisRole,
)
