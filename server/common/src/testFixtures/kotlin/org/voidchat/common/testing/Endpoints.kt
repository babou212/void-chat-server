package org.voidchat.common.testing

/** Where the test infrastructure listens. Plain data, so the property mapping below stays a pure function. */
data class Endpoints(
    val postgresHost: String,
    val postgresPort: Int,
    val postgresUser: String,
    val postgresPassword: String,
    val kafkaBootstrapServers: String,
    val redisHost: String,
    val redisPort: Int,
)

private val databaseName = Regex("[a-z][a-z0-9_]{0,62}")

/** True for names [TestInfra.properties] accepts: lower-case Postgres identifiers that need no escaping beyond quotes. */
fun isValidDatabaseName(name: String): Boolean = databaseName.matches(name)

fun Endpoints.jdbcUrl(database: String): String = "jdbc:postgresql://$postgresHost:$postgresPort/$database"

fun Endpoints.r2dbcUrl(database: String): String = "r2dbc:postgresql://$postgresHost:$postgresPort/$database"

/** The Redis URI of the shared instance, which serves both Redis roles in tests as in development. */
fun Endpoints.redisUrl(): String = "redis://$redisHost:$redisPort"

/** The Spring Boot properties that point a service at [database] and at the shared Kafka and Redis (both roles). */
fun Endpoints.springProperties(database: String): Map<String, String> =
    mapOf(
        "spring.r2dbc.url" to r2dbcUrl(database),
        "spring.r2dbc.username" to postgresUser,
        "spring.r2dbc.password" to postgresPassword,
        "spring.flyway.url" to jdbcUrl(database),
        "spring.flyway.user" to postgresUser,
        "spring.flyway.password" to postgresPassword,
        "spring.kafka.bootstrap-servers" to kafkaBootstrapServers,
        "voidchat.redis.cache.url" to redisUrl(),
        "voidchat.redis.state.url" to redisUrl(),
    )
