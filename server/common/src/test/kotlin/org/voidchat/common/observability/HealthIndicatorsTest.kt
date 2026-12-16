package org.voidchat.common.observability

import io.lettuce.core.RedisClient
import io.r2dbc.postgresql.PostgresqlConnectionConfiguration
import io.r2dbc.postgresql.PostgresqlConnectionFactory
import kotlinx.coroutines.runBlocking
import org.apache.kafka.clients.admin.Admin
import org.apache.kafka.clients.admin.AdminClientConfig
import org.junit.jupiter.api.Test
import org.postgresql.ds.PGSimpleDataSource
import org.springframework.boot.health.contributor.Health
import org.springframework.boot.health.contributor.HealthIndicator
import org.springframework.boot.health.contributor.Status
import org.testcontainers.containers.GenericContainer
import org.testcontainers.postgresql.PostgreSQLContainer
import org.voidchat.common.redis.RedisRole
import org.voidchat.common.testing.TestInfra
import org.voidchat.common.testing.eventually
import org.voidchat.common.testing.jdbcUrl
import org.voidchat.common.testing.redisUrl
import org.voidchat.common.testing.whilePaused
import kotlin.test.assertEquals
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.seconds
import kotlin.time.measureTimedValue

/**
 * The chassis' health indicators against the shared infrastructure: UP while it answers, DOWN within their timeout
 * while it is paused (a hung broker or database, which a client cannot tell from a slow one), and UP again once it
 * resumes. The containers are shared, so this class must not run alongside others; JUnit runs classes one at a time.
 */
class HealthIndicatorsTest {
    @Test
    fun `the Kafka indicator is UP while the broker answers and DOWN while it hangs`() =
        runBlocking<Unit> {
            val admin = Admin.create(mapOf(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG to TestInfra.kafka.bootstrapServers))
            KafkaHealthIndicator(admin).use { kafka -> assertUpDownUp(TestInfra.kafka, kafka) }
        }

    @Test
    fun `the Redis contributor has an indicator per configured role, UP while Redis answers and DOWN while it hangs`() =
        runBlocking<Unit> {
            RedisClient.create(TestInfra.endpoints.redisUrl()).use { client ->
                client.connect().use { state ->
                    client.connect().use { cache ->
                        val redis = redisHealthContributor(mapOf(RedisRole.STATE to state, RedisRole.CACHE to cache))
                        assertEquals(setOf("state", "cache"), redis.map { it.name() }.toSet())
                        assertEquals(setOf("state"), redisHealthContributor(mapOf(RedisRole.STATE to state)).map { it.name() }.toSet())

                        assertUpDownUp(TestInfra.redis, redis.getContributor("state") as HealthIndicator)
                        assertUpDownUp(TestInfra.redis, redis.getContributor("cache") as HealthIndicator)
                    }
                }
            }
        }

    @Test
    fun `the R2DBC database indicator is UP while Postgres answers and DOWN while it hangs`() =
        runBlocking<Unit> {
            val postgres = TestInfra.postgres
            val connections =
                PostgresqlConnectionFactory(
                    PostgresqlConnectionConfiguration
                        .builder()
                        .host(postgres.host)
                        .port(postgres.getMappedPort(PostgreSQLContainer.POSTGRESQL_PORT))
                        .username(postgres.username)
                        .password(postgres.password)
                        .database(postgres.databaseName)
                        .build(),
                )
            val database = R2dbcHealthIndicator(connections)

            assertUpDownUp(postgres) { checkNotNull(database.health().block()) }
        }

    @Test
    fun `the JDBC database indicator is UP while Postgres answers and DOWN while it hangs`() =
        runBlocking<Unit> {
            val endpoints = TestInfra.endpoints
            val dataSource =
                PGSimpleDataSource().apply {
                    setURL(endpoints.jdbcUrl(TestInfra.postgres.databaseName))
                    user = endpoints.postgresUser
                    password = endpoints.postgresPassword
                }

            assertUpDownUp(TestInfra.postgres, JdbcHealthIndicator(dataSource))
        }

    private suspend fun assertUpDownUp(
        container: GenericContainer<*>,
        indicator: HealthIndicator,
    ) = assertUpDownUp(container) { checkNotNull(indicator.health()) }

    /** [health] is UP; DOWN within 5 s while [container] is paused; and UP again within a minute once it resumes. */
    private suspend fun assertUpDownUp(
        container: GenericContainer<*>,
        health: () -> Health,
    ) {
        assertEquals(Status.UP, health().status, "Before the pause")
        whilePaused(container) {
            val (down, took) = measureTimedValue { health() }
            assertEquals(Status.DOWN, down.status, "While paused")
            assertTrue(took < 5.seconds, "The indicator took $took to report DOWN")
        }
        assertTrue(eventually(60.seconds) { health().status == Status.UP }, "Still not UP a minute after the resume")
    }
}
