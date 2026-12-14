package org.voidchat.common.testing

import arrow.core.Either
import org.springframework.test.context.DynamicPropertyRegistry
import org.testcontainers.containers.GenericContainer
import org.testcontainers.containers.wait.strategy.Wait
import org.testcontainers.kafka.KafkaContainer
import org.testcontainers.lifecycle.Startables
import org.testcontainers.postgresql.PostgreSQLContainer
import org.testcontainers.utility.DockerImageName
import java.sql.Connection
import java.sql.DriverManager
import java.sql.SQLException

/**
 * Postgres, Kafka and Redis for integration tests, started together the first time any of them is used and shared
 * by every test class in the JVM. Testcontainers removes them when the JVM exits.
 *
 * ```
 * @DynamicPropertySource
 * @JvmStatic
 * fun infra(registry: DynamicPropertyRegistry) = TestInfra.register(registry, database = "canary")
 * ```
 */
object TestInfra {
    private const val REDIS_PORT = 6379
    private const val DUPLICATE_DATABASE = "42P04"

    private val postgresContainer =
        PostgreSQLContainer(DockerImageName.parse(Images.POSTGRES))
            .withUsername("voidchat")
            .withPassword("voidchat")
            // Many Spring contexts, each with its own pool, share this one server; durability is not needed.
            .withCommand("postgres", "-c", "max_connections=500", "-c", "fsync=off")

    private val kafkaContainer =
        KafkaContainer(DockerImageName.parse(Images.KAFKA))
            // As in deploy/compose.yaml: topics are declared, never created by a stray produce.
            .withEnv("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false")

    private val redisContainer: GenericContainer<*> =
        GenericContainer(DockerImageName.parse(Images.REDIS))
            .withExposedPorts(REDIS_PORT)
            .waitingFor(Wait.forLogMessage(".*Ready to accept connections.*\\n", 1))

    // Lazy, so a failed start is retried by the next caller instead of poisoning the class.
    private val started: Unit by lazy<Unit> {
        Startables.deepStart(postgresContainer, kafkaContainer, redisContainer).join()
    }

    val postgres: PostgreSQLContainer get() = postgresContainer.also { started }
    val kafka: KafkaContainer get() = kafkaContainer.also { started }
    val redis: GenericContainer<*> get() = redisContainer.also { started }

    val endpoints: Endpoints
        get() =
            Endpoints(
                postgresHost = postgres.host,
                postgresPort = postgres.getMappedPort(PostgreSQLContainer.POSTGRESQL_PORT),
                postgresUser = postgres.username,
                postgresPassword = postgres.password,
                kafkaBootstrapServers = kafka.bootstrapServers,
                redisHost = redis.host,
                redisPort = redis.getMappedPort(REDIS_PORT),
            )

    /** Spring properties for a service using [database], which is created if it does not exist yet. */
    fun properties(database: String): Map<String, String> {
        require(isValidDatabaseName(database)) { "Not a valid database name: '$database'" }
        createDatabaseIfMissing(database)
        return endpoints.springProperties(database)
    }

    /** Adds [properties] for [database] to a Spring test's `@DynamicPropertySource`. */
    fun register(
        registry: DynamicPropertyRegistry,
        database: String,
    ) = properties(database).forEach { (name, value) -> registry.add(name) { value } }

    private fun createDatabaseIfMissing(database: String) =
        DriverManager.getConnection(postgres.jdbcUrl, postgres.username, postgres.password).use { connection ->
            if (!connection.databaseExists(database)) {
                // Two test classes may race to create it; the loser sees duplicate_database, which is fine.
                Either
                    .catchOrThrow<SQLException, Unit> {
                        connection.createStatement().use { it.execute("CREATE DATABASE \"$database\"") }
                    }.onLeft { error -> if (error.sqlState != DUPLICATE_DATABASE) throw error }
            }
        }

    private fun Connection.databaseExists(database: String): Boolean =
        prepareStatement("SELECT 1 FROM pg_database WHERE datname = ?").use { statement ->
            statement.setString(1, database)
            statement.executeQuery().use { it.next() }
        }
}
