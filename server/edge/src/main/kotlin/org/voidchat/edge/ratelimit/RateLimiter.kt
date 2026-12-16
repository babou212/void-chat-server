package org.voidchat.edge.ratelimit

/** Token buckets by key, shared by every edge instance (Redis) or held by one (in memory). */
interface RateLimiter {
    /** Takes a token from bucket [key], which allows [rate]; the request may go ahead when [Decision.allowed]. */
    suspend fun take(
        key: String,
        rate: Rate,
    ): Decision

    /** What [take] would decide now, without taking a token. */
    suspend fun peek(
        key: String,
        rate: Rate,
    ): Decision
}
