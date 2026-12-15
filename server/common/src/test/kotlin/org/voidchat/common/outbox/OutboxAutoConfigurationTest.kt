package org.voidchat.common.outbox

import org.springframework.boot.autoconfigure.AutoConfigurations
import org.springframework.boot.flyway.autoconfigure.FlywayConfigurationCustomizer
import org.springframework.boot.kafka.autoconfigure.KafkaAutoConfiguration
import org.springframework.boot.r2dbc.autoconfigure.R2dbcAutoConfiguration
import org.springframework.boot.test.context.runner.ApplicationContextRunner
import org.voidchat.common.migration.CommonMigrationsAutoConfiguration
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull

/** Which services get a relay. That one does get it is shown by the integration tests, which autowire it. */
class OutboxAutoConfigurationTest {
    private val withoutDatabase =
        ApplicationContextRunner().withConfiguration(
            AutoConfigurations.of(KafkaAutoConfiguration::class.java, OutboxAutoConfiguration::class.java),
        )

    @Test
    fun `a service without a database gets no relay`() {
        withoutDatabase.run { context ->
            assertNull(context.startupFailure)
            assertEquals(emptyMap(), context.getBeansOfType(OutboxRelay::class.java))
        }
    }

    @Test
    fun `voidchat outbox enabled set to false turns the relay off`() {
        withoutDatabase
            .withConfiguration(AutoConfigurations.of(R2dbcAutoConfiguration::class.java))
            .withPropertyValues(
                "spring.r2dbc.url=r2dbc:postgresql://localhost:5432/unused",
                "spring.r2dbc.username=unused",
                "voidchat.outbox.enabled=false",
            ).run { context ->
                assertNull(context.startupFailure)
                assertEquals(emptyMap(), context.getBeansOfType(OutboxRelay::class.java))
            }
    }

    @Test
    fun `a service with Flyway gets the common migrations`() {
        ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(CommonMigrationsAutoConfiguration::class.java))
            .run { context -> assertEquals(1, context.getBeansOfType(FlywayConfigurationCustomizer::class.java).size) }
    }
}
