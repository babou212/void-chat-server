package org.voidchat.common.migration

import org.flywaydb.core.api.configuration.FluentConfiguration
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class CommonMigrationsTest {
    @Test
    fun `the common location is added after a service's own`() {
        assertEquals(
            listOf("classpath:db/migration/canary", COMMON_MIGRATIONS),
            withCommonMigrations(listOf("classpath:db/migration/canary")),
        )
    }

    @Test
    fun `locations that already include the common one are left as they are`() {
        val including =
            listOf(
                listOf("classpath:db/migration"),
                listOf("classpath:db/migration/"),
                listOf("classpath:db"),
                listOf("classpath:db/migration/canary", COMMON_MIGRATIONS),
            )

        assertEquals(including, including.map(::withCommonMigrations))
    }

    @Test
    fun `a location that only shares a prefix, or is on the filesystem, does not include it`() {
        val others = listOf("classpath:db/migration/comm", "classpath:db/mig", "filesystem:db/migration")

        assertEquals(others.map { listOf(it, COMMON_MIGRATIONS) }, others.map { withCommonMigrations(listOf(it)) })
    }

    @Test
    fun `the customizer gives Flyway the service's locations and the common one, applied even out of order`() {
        val configuration = FluentConfiguration().locations("classpath:db/migration/canary")

        CommonMigrationsAutoConfiguration().commonMigrations().customize(configuration)

        assertEquals(
            listOf("classpath:db/migration/canary", COMMON_MIGRATIONS),
            configuration.locations.map { it.descriptor },
        )
        assertTrue(configuration.isOutOfOrder)
    }
}
