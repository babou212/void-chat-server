package org.voidchat.common.observability

import arrow.core.Either
import io.r2dbc.spi.Connection
import io.r2dbc.spi.ConnectionFactory
import io.r2dbc.spi.ValidationDepth
import org.springframework.boot.health.contributor.Health
import org.springframework.boot.health.contributor.HealthIndicator
import org.springframework.boot.health.contributor.ReactiveHealthIndicator
import reactor.core.publisher.Mono
import java.time.Duration
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ExecutionException
import java.util.concurrent.TimeUnit
import javax.sql.DataSource

/**
 * The database's health over R2DBC, as the readiness probe's `database` member: UP when a connection from
 * [connections] (the service's pool) validates against the server within [timeout]; DOWN otherwise. Boot's own R2DBC
 * indicator does the same without a timeout, so a database that hangs would hang the probe instead of failing it.
 */
class R2dbcHealthIndicator(
    private val connections: ConnectionFactory,
    private val timeout: Duration = DEFAULT_DATABASE_TIMEOUT,
) : ReactiveHealthIndicator {
    override fun health(): Mono<Health> =
        Mono
            .usingWhen(
                Mono.from(connections.create()),
                { connection -> Mono.from(connection.validate(ValidationDepth.REMOTE)) },
                Connection::close,
            ).timeout(timeout)
            .map(::validated)
            .onErrorResume { failure -> Mono.just(Health.down(failure).build()) }
}

/**
 * The database's health over JDBC, for a servlet service, as the readiness probe's `database` member: UP when a
 * connection from [dataSource] is valid within [timeout]; DOWN otherwise. The check runs on a virtual thread of its own,
 * so that a pool waiting for a connection, or a server that hangs, cannot hold the probe beyond [timeout].
 */
class JdbcHealthIndicator(
    private val dataSource: DataSource,
    private val timeout: Duration = DEFAULT_DATABASE_TIMEOUT,
) : HealthIndicator {
    override fun health(): Health {
        val valid =
            CompletableFuture.supplyAsync(
                { dataSource.connection.use { it.isValid(timeout.toSeconds().toInt().coerceAtLeast(1)) } },
                { task -> Thread.ofVirtual().name("database-health").start(task) },
            )
        return Either
            .catch { valid.get(timeout.toMillis(), TimeUnit.MILLISECONDS) }
            .fold(
                ifLeft = { failure ->
                    valid.cancel(true)
                    Health.down((failure as? ExecutionException)?.cause ?: failure).build()
                },
                ifRight = ::validated,
            )
    }
}

/** How long a database check waits. */
val DEFAULT_DATABASE_TIMEOUT: Duration = Duration.ofSeconds(2)

private fun validated(valid: Boolean): Health =
    if (valid) Health.up().build() else Health.down().withDetail("error", "The connection is not valid").build()
