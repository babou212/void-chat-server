package org.voidchat.common.grpc

import io.grpc.CallOptions
import io.grpc.Channel
import io.grpc.ClientCall
import io.grpc.ClientInterceptor
import io.grpc.ManagedChannelBuilder
import io.grpc.Metadata
import io.grpc.MethodDescriptor
import io.grpc.ServiceDescriptor
import io.grpc.Status
import org.springframework.grpc.client.ChannelBuilderOptions
import org.springframework.grpc.client.GrpcChannelBuilderCustomizer
import org.springframework.grpc.client.GrpcChannelFactory
import org.springframework.grpc.client.interceptor.DefaultDeadlineSetupClientInterceptor
import org.springframework.grpc.client.interceptor.security.BearerTokenAuthenticationInterceptor
import java.time.Clock
import java.util.concurrent.ConcurrentHashMap
import java.util.function.Supplier

/** The description of the `UNAVAILABLE` a call fails with when this service has no usable service token. */
const val NO_SERVICE_TOKEN = "no service token"

/**
 * Channels from one service to another, made by Spring gRPC's [GrpcChannelFactory], so a target is a channel name
 * under `spring.grpc.client.channel.<name>.target` or an address. On every call, from the outside in:
 *
 * 1. the default deadline, [GrpcClientProperties.deadline], when the call has none of its own;
 * 2. the token guard: without a usable service token the call fails with `UNAVAILABLE` ([NO_SERVICE_TOKEN]) and
 *    nothing is sent;
 * 3. the target's circuit breaker ([CircuitBreakers]);
 * 4. the service token as bearer token.
 *
 * Methods of the given services that declare no side effects are retried once on `UNAVAILABLE` ([retryServiceConfig]).
 * A target has one channel, made by the first call of [channel] for it and handed back by every later one.
 */
class InternalChannels(
    private val channels: GrpcChannelFactory,
    private val tokens: ServiceTokenCache,
    private val breakers: CircuitBreakers,
    private val settings: GrpcClientProperties = GrpcClientProperties(),
    private val clock: Clock = Clock.systemUTC(),
) {
    /** The channel of each target, with the names of the services it was made for. */
    private val made = ConcurrentHashMap<String, Pair<Set<String>, Channel>>()

    /**
     * The channel to [target] for calls to [services], made on the first call for [target]. Asking for a target's
     * channel with other services is a bug, since its retry policy was made for the first ones, and throws
     * [IllegalStateException].
     */
    fun channel(
        target: String,
        vararg services: ServiceDescriptor,
    ): Channel {
        val names = services.map { it.name }.toSet()
        val (madeFor, channel) = made.computeIfAbsent(target) { names to newChannel(target, services.toList()) }
        check(madeFor == names) { "The channel to $target was made for the services $madeFor, not $names" }
        return channel
    }

    private fun newChannel(
        target: String,
        services: List<ServiceDescriptor>,
    ): Channel =
        channels.createChannel(
            target,
            ChannelBuilderOptions
                .defaults()
                .withInterceptors(
                    listOf(
                        DefaultDeadlineSetupClientInterceptor(settings.deadline),
                        ServiceTokenGuard(tokens, clock),
                        CircuitBreakerInterceptor(breakers.forTarget(target)),
                        // The guard has just seen a usable token; were it to expire in between, the server says so.
                        BearerTokenAuthenticationInterceptor(Supplier { tokens.latest()?.value.orEmpty() }),
                    ),
                ).withCustomizer(ServiceConfigCustomizer<Nothing>(retryServiceConfig(services, settings.maxAttempts))),
        )
}

/**
 * The default service config of a channel for [services]: methods that declare no side effects (`isSafe`, from
 * `option idempotency_level = NO_SIDE_EFFECTS`) are tried up to [maxAttempts] times when they fail with
 * `UNAVAILABLE`; the others once. Empty when no method may be retried.
 */
fun retryServiceConfig(
    services: Collection<ServiceDescriptor>,
    maxAttempts: Int = GrpcClientProperties().maxAttempts,
): Map<String, Any> {
    val safe =
        services
            .flatMap { it.methods }
            .filter { it.isSafe }
            .map { method -> mapOf("service" to method.serviceName.orEmpty(), "method" to method.bareMethodName.orEmpty()) }
    return if (safe.isEmpty() || maxAttempts < 2) {
        emptyMap()
    } else {
        mapOf(
            "methodConfig" to
                listOf(
                    mapOf(
                        "name" to safe,
                        "retryPolicy" to
                            mapOf(
                                // grpc-java reads service config numbers as doubles and durations as strings.
                                "maxAttempts" to maxAttempts.toDouble(),
                                "initialBackoff" to "0.02s",
                                "maxBackoff" to "0.1s",
                                "backoffMultiplier" to 2.0,
                                "retryableStatusCodes" to listOf(Status.Code.UNAVAILABLE.name),
                            ),
                    ),
                ),
        )
    }
}

/** Fails a call with `UNAVAILABLE` before anything is sent when [tokens] has no usable service token. */
class ServiceTokenGuard(
    private val tokens: ServiceTokenCache,
    private val clock: Clock,
) : ClientInterceptor {
    override fun <Q, R> interceptCall(
        method: MethodDescriptor<Q, R>,
        callOptions: CallOptions,
        next: Channel,
    ): ClientCall<Q, R> =
        if (tokens.current(clock.instant()) != null) {
            next.newCall(method, callOptions)
        } else {
            RefusedCall(Status.UNAVAILABLE.withDescription(NO_SERVICE_TOKEN))
        }
}

/** A call that ends with [status] as soon as it starts, sending nothing. */
internal class RefusedCall<Q, R>(
    private val status: Status,
) : ClientCall<Q, R>() {
    override fun start(
        responseListener: Listener<R>,
        headers: Metadata,
    ) = responseListener.onClose(status, Metadata())

    override fun request(numMessages: Int) = Unit

    override fun cancel(
        message: String?,
        cause: Throwable?,
    ) = Unit

    override fun halfClose() = Unit

    override fun sendMessage(message: Q) = Unit
}

/**
 * Sets [serviceConfig] as the channel's default service config. Generic over the builder type only because Spring
 * gRPC's customizer is; it uses nothing but [ManagedChannelBuilder].
 */
private class ServiceConfigCustomizer<T : ManagedChannelBuilder<T>>(
    private val serviceConfig: Map<String, Any>,
) : GrpcChannelBuilderCustomizer<T> {
    override fun customize(
        target: String,
        builder: T,
    ) {
        if (serviceConfig.isNotEmpty()) builder.defaultServiceConfig(serviceConfig).enableRetry()
    }
}
