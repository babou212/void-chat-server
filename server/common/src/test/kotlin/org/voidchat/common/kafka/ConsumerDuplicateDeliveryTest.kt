package org.voidchat.common.kafka

import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.test.context.TestConfiguration
import org.springframework.context.annotation.Bean
import org.springframework.r2dbc.core.DatabaseClient
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.voidchat.common.idempotency.ProcessedEvents
import org.voidchat.common.testing.DuplicateDeliveryTest
import org.voidchat.common.testing.TestInfra
import org.voidchat.proto.canary.v1.CanaryEvent

/**
 * The template, used as a consumer ticket uses it: a handler that applies each ping through ProcessedEvents.once,
 * writing a row, gets the same event twice and writes one row.
 */
@SpringBootTest(
    classes = [ConsumerTestApplication::class, ConsumerDuplicateDeliveryTest.Handlers::class],
    properties = [CONSUMER_TEST_MIGRATIONS, NO_OUTBOX_RELAY, "spring.application.name=duplicate-test"],
)
class ConsumerDuplicateDeliveryTest
    @Autowired
    constructor(
        private val db: DatabaseClient,
    ) : DuplicateDeliveryTest() {
        override val topic: String = TOPIC

        override fun event(n: Int): ByteArray = ping(n.toLong()).toByteArray()

        override suspend fun effects(n: Int): Long = db.effects(n.toLong())

        @TestConfiguration(proxyBeanMethods = false)
        class Handlers {
            @Bean
            fun onceAppliedPings(
                processed: ProcessedEvents,
                db: DatabaseClient,
            ): EventHandler<CanaryEvent> =
                EventHandler(TOPIC, CanaryEvent.parser()) { event ->
                    processed.once(event.eventId) { db.insertEffect(event.eventId, event.value.pinged.id) }
                }
        }

        companion object {
            val TOPIC = newTopic("duplicates")

            @JvmStatic
            @DynamicPropertySource
            fun infra(registry: DynamicPropertyRegistry) = TestInfra.register(registry, database = "consumer_duplicates")
        }
    }
