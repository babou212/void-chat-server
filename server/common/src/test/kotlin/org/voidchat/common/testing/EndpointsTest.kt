package org.voidchat.common.testing

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class EndpointsTest {
    private val endpoints =
        Endpoints(
            postgresHost = "db",
            postgresPort = 5433,
            postgresUser = "u",
            postgresPassword = "p",
            kafkaBootstrapServers = "kafka:9092",
            redisHost = "cache",
            redisPort = 6380,
        )

    @Test
    fun `maps endpoints to the Spring properties of one database`() {
        assertEquals(
            mapOf(
                "spring.r2dbc.url" to "r2dbc:postgresql://db:5433/canary",
                "spring.r2dbc.username" to "u",
                "spring.r2dbc.password" to "p",
                "spring.flyway.url" to "jdbc:postgresql://db:5433/canary",
                "spring.flyway.user" to "u",
                "spring.flyway.password" to "p",
                "spring.kafka.bootstrap-servers" to "kafka:9092",
                "voidchat.redis.cache.url" to "redis://cache:6380",
                "voidchat.redis.state.url" to "redis://cache:6380",
            ),
            endpoints.springProperties("canary"),
        )
    }

    @Test
    fun `accepts only plain lower-case database names`() {
        assertTrue(listOf("canary", "user", "messaging_shard_0").all(::isValidDatabaseName))
        assertFalse(listOf("", "Canary", "0db", "a-b", "x\"; DROP", "a".repeat(64)).any(::isValidDatabaseName))
    }
}
