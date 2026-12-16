package org.voidchat.common.grpc

import org.springframework.boot.context.properties.ConfigurationProperties
import java.time.Duration

/**
 * How a service calls others over gRPC, under `voidchat.grpc.client`: the [deadline] of a call that sets none, how
 * many times a method without side effects is tried ([maxAttempts]), the starting values of each target's
 * [circuitBreaker], and how service tokens are renewed ([token]).
 */
@ConfigurationProperties("voidchat.grpc.client")
data class GrpcClientProperties(
    val deadline: Duration = Duration.ofMillis(250),
    val maxAttempts: Int = 2,
    val circuitBreaker: CircuitBreakerSettings = CircuitBreakerSettings(),
    val token: TokenRenewal = TokenRenewal(),
)
