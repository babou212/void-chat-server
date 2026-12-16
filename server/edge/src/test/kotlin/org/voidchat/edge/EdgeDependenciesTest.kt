package org.voidchat.edge

import kotlin.test.Test
import kotlin.test.assertTrue

/**
 * edge holds no domain types and needs no database or Kafka. Checked on what it ships, its runtime classpath, which
 * the build passes in: the test classpath has the shared test fixtures, which bring Kafka and Postgres clients for
 * other services' tests.
 */
class EdgeDependenciesTest {
    private val jars: List<String> =
        checkNotNull(System.getProperty("voidchat.edge.runtime-jars")) { "The build passes voidchat.edge.runtime-jars" }
            .split(',')
            .filter { it.isNotBlank() }

    @Test
    fun `the runtime classpath is the one the build passed`() {
        assertTrue(jars.any { it.startsWith("spring-cloud-gateway-server-webflux") }, jars.toString())
    }

    @Test
    fun `no database or Kafka jar is on the runtime classpath`() {
        val forbidden = listOf("r2dbc", "postgresql", "spring-jdbc", "flyway", "kafka-clients", "spring-kafka", "HikariCP")

        val found = jars.filter { jar -> forbidden.any { jar.contains(it, ignoreCase = true) } }

        assertTrue(found.isEmpty(), "Found $found")
    }

    @Test
    fun `no module with domain types is on the runtime classpath`() {
        // shared/proto holds the domain events and shared/protocol-mappers turns them into client types.
        val found = jars.filter { it == "proto.jar" || it.startsWith("protocol-mappers") }

        assertTrue(found.isEmpty(), "Found $found")
    }
}
