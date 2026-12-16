package org.voidchat.common.observability

import arrow.core.Either
import io.lettuce.core.api.StatefulRedisConnection
import org.springframework.boot.health.contributor.CompositeHealthContributor
import org.springframework.boot.health.contributor.Health
import org.springframework.boot.health.contributor.HealthIndicator
import org.voidchat.common.redis.RedisRole
import java.time.Duration
import java.util.concurrent.TimeUnit

/**
 * The health of one Redis role: UP when a PING on the role's [connection], the one the service uses, answers within
 * [timeout]; DOWN otherwise, so a Redis that hangs fails the probe instead of holding it.
 */
class RedisPingHealthIndicator(
    private val connection: StatefulRedisConnection<String, String>,
    private val timeout: Duration = DEFAULT_TIMEOUT,
) : HealthIndicator {
    override fun health(): Health {
        val ping = connection.async().ping()
        return Either
            .catch { ping.get(timeout.toMillis(), TimeUnit.MILLISECONDS) }
            .fold(
                ifLeft = { failure ->
                    // Leaves no PING queued on the connection behind a Redis that hangs.
                    ping.cancel(true)
                    Health.down(failure).build()
                },
                ifRight = { reply -> Health.up().withDetail("ping", reply).build() },
            )
    }

    companion object {
        /** How long a check waits for the PING. */
        val DEFAULT_TIMEOUT: Duration = Duration.ofSeconds(2)
    }
}

/**
 * Redis's health, as the readiness probe's `redis` member: one [RedisPingHealthIndicator] per role in [connections],
 * named after the role (`state`, `cache`), so that only the roles a service configures are checked.
 */
fun redisHealthContributor(
    connections: Map<RedisRole, StatefulRedisConnection<String, String>>,
    timeout: Duration = RedisPingHealthIndicator.DEFAULT_TIMEOUT,
): CompositeHealthContributor =
    CompositeHealthContributor.fromMap(
        connections.entries.associate { (role, connection) -> role.name.lowercase() to RedisPingHealthIndicator(connection, timeout) },
    )
