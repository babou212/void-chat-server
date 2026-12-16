package org.voidchat.common.grpc

import arrow.core.Either
import io.grpc.Channel
import io.grpc.Status
import io.grpc.StatusException
import io.micrometer.tracing.Tracer
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter
import io.opentelemetry.sdk.trace.SpanProcessor
import io.opentelemetry.sdk.trace.data.SpanData
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor
import kotlinx.coroutines.delay
import org.springframework.beans.factory.ObjectProvider
import org.springframework.boot.SpringBootConfiguration
import org.springframework.boot.autoconfigure.EnableAutoConfiguration
import org.springframework.boot.grpc.test.autoconfigure.AutoConfigureTestGrpcTransport
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.webtestclient.autoconfigure.AutoConfigureWebTestClient
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Import
import org.springframework.grpc.client.GrpcChannelFactory
import org.springframework.grpc.client.interceptor.security.BearerTokenAuthenticationInterceptor
import org.springframework.security.core.context.SecurityContextHolder
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.voidchat.common.testing.StubTokenEndpoint
import org.voidchat.common.testing.TestIssuer
import org.voidchat.common.testing.eventually
import org.voidchat.proto.testing.v1.EchoRequest
import org.voidchat.proto.testing.v1.EchoResponse
import org.voidchat.proto.testing.v1.ElevatedRequest
import org.voidchat.proto.testing.v1.ElevatedResponse
import org.voidchat.proto.testing.v1.FailRequest
import org.voidchat.proto.testing.v1.FailResponse
import org.voidchat.proto.testing.v1.ProbeServiceGrpc
import org.voidchat.proto.testing.v1.ProbeServiceGrpcKt.ProbeServiceCoroutineImplBase
import org.voidchat.proto.testing.v1.ProbeServiceGrpcKt.ProbeServiceCoroutineStub
import org.voidchat.proto.testing.v1.RecordRequest
import org.voidchat.proto.testing.v1.RecordResponse
import org.voidchat.proto.testing.v1.SleepRequest
import org.voidchat.proto.testing.v1.SleepResponse
import org.voidchat.proto.testing.v1.echoRequest
import org.voidchat.proto.testing.v1.echoResponse
import org.voidchat.proto.testing.v1.elevatedResponse
import org.voidchat.proto.testing.v1.failResponse
import org.voidchat.proto.testing.v1.recordResponse
import org.voidchat.proto.testing.v1.sleepResponse
import java.time.Clock
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds

/**
 * A minimal service on the gRPC chassis: the probe service from shared/proto's test fixtures, with one method that
 * asks for a scope beyond `internal`, and spans exported as soon as they end so tests can read them. The data stores
 * on the test classpath are left out: this service has none.
 */
@SpringBootConfiguration
@EnableAutoConfiguration(
    excludeName = [
        "org.springframework.boot.r2dbc.autoconfigure.R2dbcAutoConfiguration",
        "org.springframework.boot.jdbc.autoconfigure.DataSourceAutoConfiguration",
    ],
)
@Import(ProbeService::class, ProbeLedger::class)
class GrpcTestApplication {
    /** The service's own rule, next to its methods: Elevated also needs the scope `probe.admin`. */
    @Bean
    fun probeRules(): GrpcMethodRules =
        GrpcMethodRules { requests ->
            requests.methods(ELEVATED_METHOD).access(internalAnd(PROBE_ADMIN_SCOPE))
        }

    @Bean
    fun exportedSpans(): ExportedSpans = ExportedSpans()

    /** Exports each span as it ends, besides Boot's batching processor, so a test need not wait for a batch. */
    @Bean
    fun exportSpansAtOnce(spans: ExportedSpans): SpanProcessor = SimpleSpanProcessor.create(spans.exporter)

    companion object {
        const val PROBE_ADMIN_SCOPE = "probe.admin"
        val ELEVATED_METHOD: String = ProbeServiceGrpc.getElevatedMethod().fullMethodName
    }
}

/** The spans the test service has finished. */
class ExportedSpans {
    val exporter: InMemorySpanExporter = InMemorySpanExporter.create()

    fun all(): List<SpanData> = exporter.finishedSpanItems
}

/**
 * What the probe service saw, for tests to look at: how often each text arrived and who called with it. Tests use a
 * text no other test uses, since the context is shared. Mutable on purpose: it observes an effect.
 */
class ProbeLedger {
    private val attempts = ConcurrentHashMap<String, AtomicInteger>()
    private val callers = ConcurrentHashMap<String, Caller>()

    /** Counts an arrival of [text] and returns how many there have been. */
    fun arrived(text: String): Int = attempts.computeIfAbsent(text) { AtomicInteger() }.incrementAndGet()

    /** How many times [text] arrived. */
    fun arrivals(text: String): Int = attempts[text]?.get() ?: 0

    /** Notes that [text] arrived from [caller]. */
    fun saw(
        text: String,
        caller: Caller,
    ) {
        callers[text] = caller
    }

    /** Who called with [text], if it arrived. */
    fun callerOf(text: String): Caller? = callers[text]
}

/**
 * The probe service. Echo and Record fail with UNAVAILABLE when their text asks to: [UNAVAILABLE_ONCE] on its first
 * arrival, [UNAVAILABLE_ALWAYS] every time. Fail raises the [ProbeError] its kind names.
 */
class ProbeService(
    private val ledger: ProbeLedger,
    private val tracer: ObjectProvider<Tracer>,
) : ProbeServiceCoroutineImplBase() {
    override suspend fun echo(request: EchoRequest): EchoResponse {
        failIfAsked(request.text, ledger.arrived(request.text))
        return echoResponse {
            text = request.text
            traceId =
                tracer.ifAvailable
                    ?.currentSpan()
                    ?.context()
                    ?.traceId()
                    .orEmpty()
        }
    }

    override suspend fun sleep(request: SleepRequest): SleepResponse {
        delay(request.millis)
        return sleepResponse {}
    }

    override suspend fun record(request: RecordRequest): RecordResponse {
        val arrival = ledger.arrived(request.text)
        ledger.saw(request.text, currentCaller())
        failIfAsked(request.text, arrival)
        return recordResponse {}
    }

    override suspend fun fail(request: FailRequest): FailResponse =
        respond(ProbeErrors) {
            when (request.kind) {
                ProbeErrors.NOT_FOUND -> raise(ProbeError.NotFound(request.id))
                ProbeErrors.CONFLICT -> raise(ProbeError.Conflict("probe ${request.id} already exists"))
                UNKNOWN_CODE -> throw GrpcError(
                    Status.Code.FAILED_PRECONDITION,
                    UNKNOWN_CODE,
                    "No client knows this code.",
                ).toStatusException()
                BUG -> throw Status.INTERNAL.withDescription("a bug").asException()
                else -> failResponse {}
            }
        }

    /** Answers with the name of the authenticated caller, read from the security context of the coroutine. */
    override suspend fun elevated(request: ElevatedRequest): ElevatedResponse =
        elevatedResponse { text = "${request.text} as ${SecurityContextHolder.getContext().authentication?.name}" }

    private fun failIfAsked(
        text: String,
        arrival: Int,
    ) {
        if (text.startsWith(UNAVAILABLE_ALWAYS) || (text.startsWith(UNAVAILABLE_ONCE) && arrival == 1)) {
            throw Status.UNAVAILABLE.withDescription("asked to fail").asException()
        }
    }

    companion object {
        /** A text that fails its first arrival with UNAVAILABLE. */
        const val UNAVAILABLE_ONCE = "unavailable-once:"

        /** A text that fails every arrival with UNAVAILABLE. */
        const val UNAVAILABLE_ALWAYS = "unavailable-always:"

        /** A kind of Fail that answers with a domain error code no codec knows. */
        const val UNKNOWN_CODE = "probe_mystery"

        /** A kind of Fail that answers with a bare INTERNAL, as a bug does. */
        const val BUG = "bug"
    }
}

/**
 * The gRPC test service with an in-process transport, trusting [TestIssuer.shared] for its server and getting its own
 * service tokens from [identity]: the production token configuration. Every span is sampled. Test classes extend it
 * so they share one Spring context.
 */
@SpringBootTest(classes = [GrpcTestApplication::class], properties = ["management.tracing.sampling.probability=1.0"])
@AutoConfigureTestGrpcTransport
@AutoConfigureWebTestClient
abstract class GrpcChassisTest {
    companion object {
        /** Identity's token endpoint for the shared context. */
        val identity: StubTokenEndpoint by lazy { StubTokenEndpoint.start() }

        @DynamicPropertySource
        @JvmStatic
        fun issuer(registry: DynamicPropertyRegistry) {
            TestIssuer.shared.register(registry)
            identity.register(registry)
        }
    }
}

/** A stub on [channel] that sends [token] as its bearer token, or no token when it is null. */
fun probeStub(
    channel: Channel,
    token: String?,
): ProbeServiceCoroutineStub =
    ProbeServiceCoroutineStub(channel).let { stub ->
        token?.let { stub.withInterceptors(BearerTokenAuthenticationInterceptor(it)) } ?: stub
    }

/** A stub on a plain in-process channel from [channels]: none of the chassis' client defaults. */
fun probeStub(
    channels: GrpcChannelFactory,
    token: String?,
): ProbeServiceCoroutineStub = probeStub(channels.createChannel("probe"), token)

/** A stub on the chassis' channel to [target]: service tokens, deadline, retries and circuit breaker. */
fun internalProbe(
    channels: InternalChannels,
    target: String = "probe",
): ProbeServiceCoroutineStub = ProbeServiceCoroutineStub(channels.channel(target, ProbeServiceGrpc.getServiceDescriptor()))

/** Waits until [tokens] holds a service token usable on [clock]. */
suspend fun awaitServiceToken(
    tokens: ServiceTokenCache,
    timeout: Duration = 10.seconds,
    clock: Clock = Clock.systemUTC(),
) = assertTrue(eventually(timeout) { tokens.current(clock.instant()) != null }, "No service token within $timeout")

/** The status an Echo through [stub] ends with: OK, or the status it failed with. */
suspend fun echoStatus(stub: ProbeServiceCoroutineStub): Status.Code =
    Either
        .catchOrThrow<StatusException, EchoResponse> { stub.echo(echoRequest { text = "status" }) }
        .fold(ifLeft = { it.status.code }, ifRight = { Status.Code.OK })

/** Runs [call] and expects it to fail with [code]; returns the failure. */
suspend fun expectStatus(
    code: Status.Code,
    call: suspend () -> Unit,
): StatusException {
    val failure = assertFailsWith<StatusException> { call() }
    assertEquals(code, failure.status.code, failure.toString())
    return failure
}
