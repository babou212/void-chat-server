package org.voidchat.canary

import arrow.core.right
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.test.context.TestConfiguration
import org.springframework.boot.webtestclient.autoconfigure.AutoConfigureWebTestClient
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Import
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.springframework.test.web.reactive.server.WebTestClient
import org.voidchat.common.events.Topics
import org.voidchat.common.kafka.EventHandler
import org.voidchat.common.testing.TestInfra
import org.voidchat.common.testing.TestIssuer
import org.voidchat.common.testing.eventuallyFound
import org.voidchat.proto.canary.v1.CanaryEvent
import kotlin.test.assertNotNull
import kotlin.time.Duration.Companion.seconds

/**
 * canary's `/actuator/prometheus`, open without a token as the cluster scrapes it, against the real infrastructure.
 * canary consumes nothing, so the test adds a handler of canary.events, as any service that reads Kafka has, for the
 * consumer lag to be reported.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@AutoConfigureWebTestClient
@Import(MetricsEndpointTest.Consumer::class)
class MetricsEndpointTest
    @Autowired
    constructor(
        private val client: WebTestClient,
    ) {
        @Test
        fun `the prometheus endpoint lists the outbox backlog and its oldest row's age, the HTTP server timer and the consumer lag`() =
            runBlocking<Unit> {
                // A request, so that the HTTP server timer has something to report.
                client
                    .get()
                    .uri("/actuator/health")
                    .exchange()
                    .expectStatus()
                    .isOk

                val missing = eventuallyFound(30.seconds) { missingFrom(scrape()).takeIf { it.isEmpty() } }

                assertNotNull(missing, "Still missing after 30 s: ${missingFrom(scrape())}")
            }

        private fun scrape(): String =
            client
                .get()
                .uri("/actuator/prometheus")
                .exchange()
                .expectStatus()
                .isOk
                .bodyText()

        /** The [EXPECTED] metrics that no sample line of [exposition] reports. */
        private fun missingFrom(exposition: String): List<String> {
            val samples = exposition.lines().filterNot { it.startsWith("#") }
            return EXPECTED.filter { name -> samples.none { it.startsWith(name) } }
        }

        /** A handler of canary.events that does nothing with what it reads. */
        @TestConfiguration(proxyBeanMethods = false)
        class Consumer {
            @Bean
            fun canaryEventsReader(): EventHandler<CanaryEvent> = EventHandler(Topics.CANARY_EVENTS, CanaryEvent.parser()) { Unit.right() }
        }

        companion object {
            private val EXPECTED =
                listOf(
                    "voidchat_outbox_backlog",
                    "voidchat_outbox_oldest_age_seconds",
                    "http_server_requests_seconds",
                    "kafka_consumer_fetch_manager_records_lag_max",
                )

            @JvmStatic
            @DynamicPropertySource
            fun infra(registry: DynamicPropertyRegistry) {
                TestInfra.register(registry, database = "canary_metrics")
                TestIssuer.shared.register(registry)
            }
        }
    }
