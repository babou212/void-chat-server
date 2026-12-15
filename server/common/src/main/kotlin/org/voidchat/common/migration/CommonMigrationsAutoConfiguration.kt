package org.voidchat.common.migration

import org.flywaydb.core.Flyway
import org.springframework.boot.autoconfigure.AutoConfiguration
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass
import org.springframework.boot.flyway.autoconfigure.FlywayConfigurationCustomizer
import org.springframework.context.annotation.Bean

/** Where server/common keeps its migrations, versioned 0.x so that they run before a service's own (V1 on). */
const val COMMON_MIGRATIONS = "classpath:db/migration/common"

/**
 * Adds server/common's migrations (the outbox table, for one) to every service that runs Flyway, keeping the
 * service's own locations. Separate from the outbox auto-configuration so that turning the relay off never drops
 * the table that appends write to.
 */
@AutoConfiguration
@ConditionalOnClass(Flyway::class, FlywayConfigurationCustomizer::class)
class CommonMigrationsAutoConfiguration {
    @Bean
    fun commonMigrations(): FlywayConfigurationCustomizer =
        FlywayConfigurationCustomizer { configuration ->
            val locations = configuration.locations.map { it.descriptor }
            configuration.locations(*withCommonMigrations(locations).toTypedArray())
            // Common migrations are numbered 0.x so that a new database gets them before the service's own, but a
            // later version of server/common can bring a new one (V0_2 after V0_1) to a database that has already
            // applied the service's V1. Flyway would refuse it as out of order; this applies it.
            configuration.outOfOrder(true)
        }
}

/**
 * [locations] (Flyway location descriptors) with [COMMON_MIGRATIONS] added, unless one of them already includes it.
 * Flyway searches a location's subdirectories too, so the default `classpath:db/migration` already finds the
 * common migrations, and adding them again would make Flyway see each of them twice.
 */
fun withCommonMigrations(locations: List<String>): List<String> =
    if (locations.any { "$COMMON_MIGRATIONS/".startsWith("${it.trimEnd('/')}/") }) locations else locations + COMMON_MIGRATIONS
