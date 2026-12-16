package org.voidchat.common.grpc

import io.github.resilience4j.circuitbreaker.CircuitBreaker
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry
import io.grpc.CallOptions
import io.grpc.Channel
import io.grpc.ClientCall
import io.grpc.ClientInterceptor
import io.grpc.ForwardingClientCall.SimpleForwardingClientCall
import io.grpc.ForwardingClientCallListener.SimpleForwardingClientCallListener
import io.grpc.Metadata
import io.grpc.MethodDescriptor
import io.grpc.Status
import java.time.Duration
import java.util.concurrent.atomic.AtomicBoolean

/**
 * The circuit breakers of the gRPC client, one per target: after [CircuitBreakerSettings.minimumNumberOfCalls] calls,
 * once [CircuitBreakerSettings.failureRateThreshold] percent of the last [CircuitBreakerSettings.slidingWindowSize]
 * failed the target ([isTargetFailure]), calls to it fail at once with `UNAVAILABLE` for
 * [CircuitBreakerSettings.waitDurationInOpenState], then [CircuitBreakerSettings.permittedNumberOfCallsInHalfOpenState]
 * trial calls decide whether it closes again.
 */
class CircuitBreakers(
    val registry: CircuitBreakerRegistry,
) {
    /** The breaker of [target], made on first use. */
    fun forTarget(target: String): CircuitBreaker = registry.circuitBreaker(target)

    companion object {
        /** Breakers with [settings] for every target. */
        fun of(settings: CircuitBreakerSettings = CircuitBreakerSettings()): CircuitBreakers =
            CircuitBreakers(CircuitBreakerRegistry.of(circuitBreakerConfig(settings)))
    }
}

/** The starting values of each target's breaker, under `voidchat.grpc.client.circuit-breaker`. */
data class CircuitBreakerSettings(
    val failureRateThreshold: Float = 50f,
    val slidingWindowSize: Int = 20,
    val minimumNumberOfCalls: Int = 10,
    val waitDurationInOpenState: Duration = Duration.ofSeconds(5),
    val permittedNumberOfCallsInHalfOpenState: Int = 3,
)

/** The resilience4j configuration of [settings]: a window of the last calls, by count. */
fun circuitBreakerConfig(settings: CircuitBreakerSettings): CircuitBreakerConfig =
    CircuitBreakerConfig
        .custom()
        .failureRateThreshold(settings.failureRateThreshold)
        .slidingWindow(settings.slidingWindowSize, settings.minimumNumberOfCalls, CircuitBreakerConfig.SlidingWindowType.COUNT_BASED)
        .waitDurationInOpenState(settings.waitDurationInOpenState)
        .permittedNumberOfCallsInHalfOpenState(settings.permittedNumberOfCallsInHalfOpenState)
        .build()

/**
 * Whether a call that ended with [code] says the target is in trouble: it is unreachable or overloaded, too slow, or
 * failed in a way no caller asked for. Domain errors (`NOT_FOUND`, `ALREADY_EXISTS`, `FAILED_PRECONDITION` and the
 * like) and refusals (`UNAUTHENTICATED`, `PERMISSION_DENIED`) are answers, so they count as successes.
 */
fun isTargetFailure(code: Status.Code): Boolean = code in TARGET_FAILURES

private val TARGET_FAILURES = setOf(Status.Code.UNAVAILABLE, Status.Code.DEADLINE_EXCEEDED, Status.Code.INTERNAL, Status.Code.UNKNOWN)

/**
 * Puts each call through [breaker]: an open breaker fails the call with `UNAVAILABLE` before anything is sent;
 * otherwise the status the call ends with is recorded. A call the caller cancels says nothing about the target and
 * is not recorded.
 */
class CircuitBreakerInterceptor(
    private val breaker: CircuitBreaker,
) : ClientInterceptor {
    override fun <Q, R> interceptCall(
        method: MethodDescriptor<Q, R>,
        callOptions: CallOptions,
        next: Channel,
    ): ClientCall<Q, R> =
        if (breaker.tryAcquirePermission()) {
            RecordedCall(next.newCall(method, callOptions), breaker)
        } else {
            RefusedCall(Status.UNAVAILABLE.withDescription("circuit breaker of ${breaker.name} is ${breaker.state}"))
        }
}

/** A call that holds a permission of [breaker], and records its outcome or gives the permission back. */
private class RecordedCall<Q, R>(
    delegate: ClientCall<Q, R>,
    private val breaker: CircuitBreaker,
) : SimpleForwardingClientCall<Q, R>(delegate) {
    // The one piece of state: whether the call started, since a call cancelled before it starts never closes.
    private val started = AtomicBoolean(false)

    override fun start(
        responseListener: Listener<R>,
        headers: Metadata,
    ) {
        started.set(true)
        val startedAt = breaker.currentTimestamp
        super.start(
            object : SimpleForwardingClientCallListener<R>(responseListener) {
                override fun onClose(
                    status: Status,
                    trailers: Metadata,
                ) {
                    record(status, breaker.currentTimestamp - startedAt)
                    super.onClose(status, trailers)
                }
            },
            headers,
        )
    }

    override fun cancel(
        message: String?,
        cause: Throwable?,
    ) {
        if (!started.get()) breaker.releasePermission()
        super.cancel(message, cause)
    }

    private fun record(
        status: Status,
        duration: Long,
    ) = when {
        status.code == Status.Code.CANCELLED -> breaker.releasePermission()
        isTargetFailure(status.code) -> breaker.onError(duration, breaker.timestampUnit, status.asRuntimeException())
        else -> breaker.onSuccess(duration, breaker.timestampUnit)
    }
}
