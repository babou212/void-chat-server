package org.voidchat.common.grpc

import io.github.resilience4j.circuitbreaker.CircuitBreaker
import io.grpc.Status
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.voidchat.common.grpc.ProbeService.Companion.UNAVAILABLE_ALWAYS
import org.voidchat.proto.testing.v1.echoRequest
import org.voidchat.proto.testing.v1.failRequest
import org.voidchat.proto.testing.v1.recordRequest
import java.util.UUID
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class CircuitBreakerTest
    @Autowired
    constructor(
        private val channels: InternalChannels,
        private val tokens: ServiceTokenCache,
        private val breakers: CircuitBreakers,
        private val ledger: ProbeLedger,
    ) : GrpcChassisTest() {
        @Test
        fun `after the breaker's minimum of failures the next call fails UNAVAILABLE without reaching the server`() =
            runBlocking<Unit> {
                // A target of its own, so no other test's calls count towards its breaker.
                val target = "breaker-${UUID.randomUUID()}"
                val stub = internalProbe(channels, target)
                awaitServiceToken(tokens)
                val text = "$UNAVAILABLE_ALWAYS${UUID.randomUUID()}"

                (1..MINIMUM_CALLS).forEach { _ ->
                    expectStatus(
                        Status.Code.UNAVAILABLE,
                    ) { stub.record(recordRequest { this.text = text }) }
                }
                val refused = expectStatus(Status.Code.UNAVAILABLE) { stub.record(recordRequest { this.text = text }) }

                assertEquals(MINIMUM_CALLS, ledger.arrivals(text), "The call after the breaker opened reached the server")
                assertEquals(CircuitBreaker.State.OPEN, breakers.forTarget(target).state)
                assertTrue(
                    refused.status.description
                        .orEmpty()
                        .contains("circuit breaker"),
                    refused.toString(),
                )
            }

        @Test
        fun `domain errors leave the breaker closed`() =
            runBlocking<Unit> {
                val target = "breaker-${UUID.randomUUID()}"
                val stub = internalProbe(channels, target)
                awaitServiceToken(tokens)
                val text = "after-domain-errors-${UUID.randomUUID()}"

                (1..MINIMUM_CALLS).forEach { id ->
                    expectStatus(Status.Code.NOT_FOUND) {
                        stub.fail(
                            failRequest {
                                kind =
                                    ProbeErrors.NOT_FOUND
                                ; this.id = id.toLong()
                            },
                        )
                    }
                }
                stub.echo(echoRequest { this.text = text })

                assertEquals(1, ledger.arrivals(text))
                assertEquals(CircuitBreaker.State.CLOSED, breakers.forTarget(target).state)
            }

        private companion object {
            /** voidchat.grpc.client.circuit-breaker.minimum-number-of-calls, at its default. */
            const val MINIMUM_CALLS = 10
        }
    }
