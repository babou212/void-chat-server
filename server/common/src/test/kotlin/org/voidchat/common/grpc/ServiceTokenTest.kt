package org.voidchat.common.grpc

import io.grpc.Status
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.voidchat.common.testing.StubTokenEndpoint
import org.voidchat.common.testing.TestIssuer
import org.voidchat.common.testing.eventually
import org.voidchat.proto.testing.v1.ProbeServiceGrpcKt.ProbeServiceCoroutineStub
import org.voidchat.proto.testing.v1.echoRequest
import java.time.Clock
import java.time.Duration
import java.time.Instant
import java.util.UUID
import kotlin.test.assertEquals
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds

class ServiceTokenTest
    @Autowired
    constructor(
        private val channels: InternalChannels,
        private val tokens: ServiceTokenCache,
    ) : GrpcChassisTest() {
        @Test
        fun `100 calls in a row make one token request`() =
            runBlocking<Unit> {
                val stub = internalProbe(channels)
                awaitServiceToken(tokens)

                (1..100).forEach { stub.echo(echoRequest { text = "token-$it" }) }

                assertEquals(1, identity.requests())
            }
    }

/** Timings small enough for a test: tokens renewed no sooner than 200 ms after they arrive, retried every 100 to 200 ms. */
private const val FAST_RENEWAL = "voidchat.grpc.client.token.min-renewal-interval=200ms"
private const val FAST_FIRST_RETRY = "voidchat.grpc.client.token.first-retry=100ms"
private const val FAST_MAX_RETRY = "voidchat.grpc.client.token.max-retry=200ms"

/**
 * The context of a test that needs its own token endpoint: an in-process server of its own named [name], since the test
 * transport's server name is one per JVM and the shared context already uses it.
 */
private fun ownContext(
    registry: DynamicPropertyRegistry,
    identity: StubTokenEndpoint,
    name: String,
) {
    TestIssuer.shared.register(registry)
    identity.register(registry)
    registry.add("spring.grpc.server.inprocess.name") { name }
    registry.add("spring.grpc.server.port") { 0 }
}

@SpringBootTest(classes = [GrpcTestApplication::class], properties = [FAST_RENEWAL, FAST_FIRST_RETRY, FAST_MAX_RETRY])
class ServiceTokenOutageTest
    @Autowired
    constructor(
        private val channels: InternalChannels,
        private val tokens: ServiceTokenCache,
    ) {
        @Test
        fun `calls keep working while the token endpoint is down, until the token expires, then recover by themselves`() =
            runBlocking<Unit> {
                val stub = internalProbe(channels, "in-process:$SERVER")
                awaitServiceToken(tokens)

                identity.stop()
                val token = checkNotNull(tokens.latest())

                // Renewal is due after a second and fails, but the cached token still serves until it expires.
                assertTrue(succeedsUntil(stub, token.expiresAt - Duration.ofMillis(300)), "A call failed before the token expired")
                assertTrue(
                    eventually(3.seconds) { echoStatus(stub) == Status.Code.UNAVAILABLE },
                    "Calls still succeed after the token expired",
                )

                identity.start()

                assertTrue(eventually(3.seconds) { echoStatus(stub) == Status.Code.OK }, "Calls did not recover once the endpoint was back")
            }

        /** Calls every 100 ms until [until] on [clock], and returns whether every call succeeded. */
        private tailrec suspend fun succeedsUntil(
            stub: ProbeServiceCoroutineStub,
            until: Instant,
            clock: Clock = Clock.systemUTC(),
        ): Boolean =
            when {
                clock.instant() >= until -> true
                echoStatus(stub) != Status.Code.OK -> false
                else -> {
                    delay(100.milliseconds)
                    succeedsUntil(stub, until, clock)
                }
            }

        companion object {
            private const val SERVER = "token-outage"
            private val identity = StubTokenEndpoint.start(expiresIn = Duration.ofSeconds(2))

            @DynamicPropertySource
            @JvmStatic
            fun properties(registry: DynamicPropertyRegistry) = ownContext(registry, identity, SERVER)
        }
    }

@SpringBootTest(classes = [GrpcTestApplication::class], properties = [FAST_RENEWAL, FAST_FIRST_RETRY, FAST_MAX_RETRY])
class ServiceTokenStartupTest
    @Autowired
    constructor(
        private val channels: InternalChannels,
        private val ledger: ProbeLedger,
    ) {
        @Test
        fun `a client that starts while the token endpoint is down starts, and its calls are UNAVAILABLE until it has a token`() =
            runBlocking<Unit> {
                val stub = internalProbe(channels, "in-process:$SERVER")
                val text = "early-${UUID.randomUUID()}"

                val refused = expectStatus(Status.Code.UNAVAILABLE) { stub.echo(echoRequest { this.text = text }) }

                assertEquals(NO_SERVICE_TOKEN, refused.status.description)
                assertEquals(0, ledger.arrivals(text), "A call without a token was sent")

                identity.start()

                assertTrue(eventually(3.seconds) { echoStatus(stub) == Status.Code.OK }, "Calls did not succeed once the endpoint was up")
            }

        companion object {
            private const val SERVER = "token-startup"

            /** Down from before the service starts. */
            private val identity = StubTokenEndpoint.start().also(StubTokenEndpoint::stop)

            @DynamicPropertySource
            @JvmStatic
            fun properties(registry: DynamicPropertyRegistry) = ownContext(registry, identity, SERVER)
        }
    }
