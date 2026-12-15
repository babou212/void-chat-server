package org.voidchat.common.testing

import io.lettuce.core.RedisClient
import org.junit.jupiter.api.Order
import org.junit.jupiter.api.Test
import java.sql.DriverManager
import java.util.UUID
import java.util.concurrent.TimeUnit
import kotlin.test.assertEquals
import kotlin.time.Duration.Companion.seconds

/** A sample integration test: reaches Postgres, Kafka and Redis through the shared fixtures. */
@Order(1) // before SharedContainersTest, which checks it was given the same containers
class TestInfraTest {
    @Test
    fun `connects to Postgres through the properties of a database it creates`() {
        val properties = TestInfra.properties("sample")
        val url = properties.getValue("spring.flyway.url")
        val user = properties.getValue("spring.flyway.user")
        val password = properties.getValue("spring.flyway.password")

        val database =
            DriverManager.getConnection(url, user, password).use { connection ->
                connection.createStatement().use { statement ->
                    statement.executeQuery("SELECT current_database()").use { result ->
                        check(result.next())
                        result.getString(1)
                    }
                }
            }

        assertEquals("sample", database)
        // Asking again for an existing database is fine.
        assertEquals(properties, TestInfra.properties("sample"))
    }

    @Test
    fun `sends to Kafka and reads it back`() {
        val topic = "sample-${UUID.randomUUID()}"
        KafkaProbe().use { probe ->
            probe.createTopic(topic, partitions = 3)
            probe.send(topic, "to partition two".encodeToByteArray(), partition = 2).get(10, TimeUnit.SECONDS)
            probe.send(topic, "by key".encodeToByteArray(), key = "k".encodeToByteArray()).get(10, TimeUnit.SECONDS)

            val records = probe.collect(topic, timeout = 10.seconds, atLeast = 2)

            assertEquals(setOf("to partition two", "by key"), records.map { it.value()?.decodeToString() }.toSet())
            assertEquals(2, records.single { it.value()?.decodeToString() == "to partition two" }.partition())
        }
    }

    @Test
    fun `talks to Redis`() {
        val properties = TestInfra.properties("sample")
        val uri = properties.getValue("voidchat.redis.state.url")
        // One instance serves both roles here, as in development.
        assertEquals(uri, properties.getValue("voidchat.redis.cache.url"))
        RedisClient.create(uri).use { client ->
            client.connect().use { connection ->
                connection.sync().set("sample", "value")
                assertEquals("value", connection.sync().get("sample"))
            }
        }
    }

    @Test
    fun `shares its containers with the other test classes`() {
        assertEquals(
            1,
            ContainerSightings
                .record(TestInfraTest::class)
                .values
                .toSet()
                .size,
        )
    }
}
