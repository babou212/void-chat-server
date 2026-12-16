package org.voidchat.common.migration

import org.flywaydb.core.Flyway
import org.flywaydb.core.api.FlywayException
import org.flywaydb.core.api.configuration.FluentConfiguration
import org.voidchat.common.testing.TestInfra
import java.sql.DriverManager
import java.util.UUID
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

/**
 * A database that has applied a service's V1 and then gets a server/common with a new 0.x migration, as when a
 * service upgrades server/common. Flyway, configured as every service is, applies it. Each run uses a new schema.
 */
class MigrationOrderTest {
    private val properties = TestInfra.properties("migration_order")
    private val schema = "order_${UUID.randomUUID().toString().replace("-", "")}"

    @Test
    fun `a common migration that arrives after a service's V1 is applied`() {
        // As deployed so far: the common migrations, then the service's V1.
        flyway(SERVICE).migrate()

        // Without out-of-order migrations Flyway refuses the new 0.9, which sorts before V1.
        assertFailsWith<FlywayException> { flyway(SERVICE, LATE_COMMON) { outOfOrder(false) }.migrate() }
        val upgraded = flyway(SERVICE, LATE_COMMON).migrate()

        assertEquals(listOf("0.9"), upgraded.migrations.map { it.version })
        assertEquals(
            listOf("0.1", "0.2", "0.3", "1", "0.9"),
            // The schema Flyway created comes first, without a version.
            flyway(SERVICE, LATE_COMMON).info().applied().mapNotNull { it.version?.version },
        )
        assertTrue(tableExists("late_common_table"))
    }

    /** Flyway for [locations] in this test's schema, set up as Boot sets it up in a service, then [adjust]ed. */
    private fun flyway(
        vararg locations: String,
        adjust: FluentConfiguration.() -> Unit = {},
    ): Flyway {
        val configuration =
            Flyway
                .configure()
                .dataSource(
                    properties.getValue("spring.flyway.url"),
                    properties.getValue("spring.flyway.user"),
                    properties.getValue("spring.flyway.password"),
                ).schemas(schema)
                .locations(*locations)
        CommonMigrationsAutoConfiguration().commonMigrations().customize(configuration)
        return configuration.apply(adjust).load()
    }

    private fun tableExists(table: String): Boolean =
        DriverManager
            .getConnection(
                properties.getValue("spring.flyway.url"),
                properties.getValue("spring.flyway.user"),
                properties.getValue("spring.flyway.password"),
            ).use { connection ->
                connection.prepareStatement(TABLE_EXISTS).use { statement ->
                    statement.setString(1, schema)
                    statement.setString(2, table)
                    statement.executeQuery().use { it.next() }
                }
            }

    private companion object {
        const val SERVICE = "classpath:db/migration/order-test/service"
        const val LATE_COMMON = "classpath:db/migration/order-test/late"
        const val TABLE_EXISTS = "SELECT 1 FROM information_schema.tables WHERE table_schema = ? AND table_name = ?"
    }
}
