package org.voidchat.mvcsample

import org.springframework.test.context.DynamicPropertyRegistry
import org.voidchat.common.testing.TestInfra
import org.voidchat.common.testing.jdbcUrl

/** The database of every mvc-sample test. */
const val DATABASE = "mvc_sample"

/**
 * The properties that point mvc-sample at the test infrastructure: [TestInfra]'s properties for [DATABASE] (R2DBC for
 * the relay, Flyway, Kafka), plus the JDBC DataSource a servlet service runs on.
 */
fun infraProperties(): Map<String, String> {
    val endpoints = TestInfra.endpoints
    return TestInfra.properties(DATABASE) +
        mapOf(
            "spring.datasource.url" to endpoints.jdbcUrl(DATABASE),
            "spring.datasource.username" to endpoints.postgresUser,
            "spring.datasource.password" to endpoints.postgresPassword,
        )
}

/** Adds [infraProperties] to a Spring test's `@DynamicPropertySource`. */
fun registerInfra(registry: DynamicPropertyRegistry) = infraProperties().forEach { (name, value) -> registry.add(name) { value } }
