package org.voidchat.common.kafka

import arrow.core.right
import org.apache.kafka.clients.admin.Admin
import org.apache.kafka.clients.admin.AdminClientConfig
import org.springframework.boot.autoconfigure.AutoConfigurations
import org.springframework.boot.kafka.autoconfigure.KafkaAutoConfiguration
import org.springframework.boot.test.context.runner.ApplicationContextRunner
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.voidchat.common.testing.TestInfra
import org.voidchat.proto.canary.v1.CanaryEvent
import java.util.UUID
import java.util.concurrent.TimeUnit
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

/** Which services get event consumers, and the startup checks. Consuming itself is in EventConsumerTest. */
class EventConsumersAutoConfigurationTest {
    private val runner =
        ApplicationContextRunner().withConfiguration(
            AutoConfigurations.of(KafkaAutoConfiguration::class.java, EventConsumersAutoConfiguration::class.java),
        )

    @Test
    fun `a service without handlers gets no consumers, and needs no name`() {
        runner.run { context ->
            assertNull(context.startupFailure)
            assertEquals(emptyMap(), context.getBeansOfType(EventConsumers::class.java))
        }
    }

    @Test
    fun `a service with handlers and no spring application name fails to start, saying so`() {
        runner.withUserConfiguration(TwoTopics::class.java).run { context ->
            val failure = assertNotNull(context.startupFailure)
            assertTrue(failure.messages().any { "spring.application.name must be set" in it }, "Failed with ${failure.messages()}")
        }
    }

    @Test
    fun `two handlers for one topic fail the startup`() {
        runner
            .withUserConfiguration(OneTopicTwice::class.java)
            .withPropertyValues("spring.application.name=svc")
            .run { context ->
                val failure = assertNotNull(context.startupFailure)
                assertTrue(failure.messages().any { "More than one EventHandler for [first]" in it }, "Failed with ${failure.messages()}")
            }
    }

    @Test
    fun `a service with both mistakes fails to start, naming both at once`() {
        runner.withUserConfiguration(OneTopicTwice::class.java).run { context ->
            val failure = assertNotNull(context.startupFailure)
            assertTrue(
                failure.messages().any { "spring.application.name must be set" in it && "More than one EventHandler for [first]" in it },
                "Failed with ${failure.messages()}",
            )
        }
    }

    @Test
    fun `each handler gets a container in the service's group, and its dead-letter topic is created at startup`() {
        runner
            .withUserConfiguration(TwoTopics::class.java)
            .withPropertyValues("spring.application.name=svc", "spring.kafka.bootstrap-servers=${TestInfra.kafka.bootstrapServers}")
            .run { context ->
                assertNull(context.startupFailure)
                val consumers = context.getBean(EventConsumers::class.java)
                assertEquals("svc", consumers.group)
                assertTrue(listOf(FIRST, SECOND).all { consumers.container(it)?.isRunning == true })
                val topics =
                    Admin.create(mapOf(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG to TestInfra.kafka.bootstrapServers)).use { admin ->
                        admin.listTopics().names().get(10, TimeUnit.SECONDS)
                    }
                assertTrue(topics.containsAll(listOf("$FIRST.svc.dlq", "$SECOND.svc.dlq")), "Topics: $topics")
            }
    }

    private companion object {
        val FIRST = "first-${UUID.randomUUID()}"
        val SECOND = "second-${UUID.randomUUID()}"
    }

    private fun Throwable.messages(): List<String> = generateSequence(this) { it.cause }.mapNotNull { it.message }.toList()

    @Configuration(proxyBeanMethods = false)
    class TwoTopics {
        @Bean
        fun first(): EventHandler<CanaryEvent> = EventHandler(FIRST, CanaryEvent.parser()) { Unit.right() }

        @Bean
        fun second(): EventHandler<CanaryEvent> = EventHandler(SECOND, CanaryEvent.parser()) { Unit.right() }
    }

    @Configuration(proxyBeanMethods = false)
    class OneTopicTwice {
        @Bean
        fun first(): EventHandler<CanaryEvent> = EventHandler("first", CanaryEvent.parser()) { Unit.right() }

        @Bean
        fun again(): EventHandler<CanaryEvent> = EventHandler("first", CanaryEvent.parser()) { Unit.right() }
    }
}
