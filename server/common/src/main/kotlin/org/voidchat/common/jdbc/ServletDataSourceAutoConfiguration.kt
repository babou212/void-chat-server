package org.voidchat.common.jdbc

import com.zaxxer.hikari.HikariDataSource
import org.springframework.beans.factory.ObjectProvider
import org.springframework.boot.autoconfigure.AutoConfiguration
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean
import org.springframework.boot.autoconfigure.condition.ConditionalOnWebApplication
import org.springframework.boot.context.properties.ConfigurationProperties
import org.springframework.boot.context.properties.EnableConfigurationProperties
import org.springframework.boot.jdbc.autoconfigure.DataSourceAutoConfiguration
import org.springframework.boot.jdbc.autoconfigure.DataSourceProperties
import org.springframework.boot.r2dbc.autoconfigure.R2dbcAutoConfiguration
import org.springframework.boot.transaction.autoconfigure.TransactionManagerCustomizers
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Primary
import org.springframework.core.env.Environment
import org.springframework.jdbc.datasource.DataSourceTransactionManager
import org.springframework.jdbc.support.JdbcTransactionManager
import org.springframework.transaction.PlatformTransactionManager
import javax.sql.DataSource

/**
 * The JDBC pool of a servlet service that also has R2DBC for its outbox relay, as identity does (VOID-103): Hikari,
 * from `spring.datasource.*` and `spring.datasource.hikari.*`, as Boot would build it.
 *
 * Boot's own [DataSourceAutoConfiguration] backs off whenever an R2DBC `ConnectionFactory` bean exists, and the relay
 * needs one, so without this such a service would have no `DataSource`, `JdbcClient` or JDBC transactions. This takes
 * its place only then: in a servlet application with a `ConnectionFactory` and no `DataSource` of its own. Boot's
 * JDBC transaction manager, `JdbcTemplate`, `JdbcClient`, Flyway, health and pool metrics build on it as usual.
 *
 * Unlike Boot's, it reads `spring.datasource.*` only, not other connection details (such as a Testcontainers service
 * connection).
 *
 * Boot declares a transaction manager for each pool, a JDBC one and an R2DBC one, and `@Transactional`, which finds
 * its manager by type when none is named, would not know which to use. So this also declares the JDBC one, as the
 * primary `transactionManager`: `@Transactional` gets JDBC transactions, and the R2DBC manager stays for what runs
 * reactively. A service needs no exclusion for it.
 */
@AutoConfiguration(after = [R2dbcAutoConfiguration::class], before = [DataSourceAutoConfiguration::class])
@ConditionalOnWebApplication(type = ConditionalOnWebApplication.Type.SERVLET)
@ConditionalOnClass(name = ["com.zaxxer.hikari.HikariDataSource", "io.r2dbc.spi.ConnectionFactory"])
@ConditionalOnBean(type = ["io.r2dbc.spi.ConnectionFactory"])
@ConditionalOnMissingBean(DataSource::class)
@EnableConfigurationProperties(DataSourceProperties::class)
class ServletDataSourceAutoConfiguration {
    /** Hikari, from `spring.datasource.*`, then tuned by `spring.datasource.hikari.*`. */
    @Bean
    @ConfigurationProperties("spring.datasource.hikari")
    fun dataSource(properties: DataSourceProperties): HikariDataSource =
        properties
            .initializeDataSourceBuilder()
            .type(HikariDataSource::class.java)
            .build()
            .apply { properties.name?.takeIf { it.isNotBlank() }?.let { poolName = it } }

    /**
     * The JDBC transaction manager, as Boot would build it (with exception translation unless
     * `spring.dao.exceptiontranslation.enabled` is false, and Boot's customizers), but primary over the R2DBC one.
     */
    @Bean("transactionManager")
    @Primary
    @ConditionalOnMissingBean(PlatformTransactionManager::class)
    fun transactionManager(
        environment: Environment,
        dataSource: DataSource,
        customizers: ObjectProvider<TransactionManagerCustomizers>,
    ): DataSourceTransactionManager {
        val translatesExceptions = environment.getProperty(EXCEPTION_TRANSLATION, Boolean::class.java, true)
        return (if (translatesExceptions) JdbcTransactionManager(dataSource) else DataSourceTransactionManager(dataSource))
            .also { manager -> customizers.ifAvailable { it.customize(manager) } }
    }

    private companion object {
        const val EXCEPTION_TRANSLATION = "spring.dao.exceptiontranslation.enabled"
    }
}
