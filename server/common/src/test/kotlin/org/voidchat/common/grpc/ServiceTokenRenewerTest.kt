package org.voidchat.common.grpc

import arrow.core.Either
import arrow.core.left
import arrow.core.right
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import io.micrometer.observation.ObservationRegistry
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Test
import org.springframework.boot.security.oauth2.client.autoconfigure.OAuth2ClientProperties
import org.voidchat.common.testing.StubTokenEndpoint
import org.voidchat.common.testing.eventually
import java.time.Clock
import java.time.Duration
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertIs
import kotlin.test.assertNull
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.seconds
import kotlin.time.TimeSource

class ServiceTokenRenewerTest {
    private val renewal =
        TokenRenewal(minRenewalInterval = Duration.ofMillis(50), firstRetry = Duration.ofMillis(10), maxRetry = Duration.ofMillis(20))
    private val clock = Clock.systemUTC()

    @Test
    fun `start does not wait for identity`() {
        val answer = CountDownLatch(1)
        val tokens = ServiceTokenCache()
        val renewer = ServiceTokenRenewer(tokens, { answer.await(10, TimeUnit.SECONDS).let { token("late").right() } }, renewal, clock)

        val started = TimeSource.Monotonic.markNow()
        renewer.start()

        assertTrue(started.elapsedNow() < 1.seconds, "start took ${started.elapsedNow()}")
        assertNull(tokens.current(clock.instant()))
        answer.countDown()
        renewer.stop()
    }

    @Test
    fun `renewals are counted by outcome and the token's time to live is a gauge`() =
        runBlocking<Unit> {
            val answers =
                listOf<Either<ServiceTokenFailure, ServiceToken>>(
                    ServiceTokenFailure.Unreachable("connection refused").left(),
                    ServiceTokenFailure.Refused("invalid_client").left(),
                )
            val asked = AtomicInteger()
            val tokens = ServiceTokenCache()
            val meters = SimpleMeterRegistry()
            val renewer =
                ServiceTokenRenewer(
                    tokens,
                    { answers.getOrElse(asked.getAndIncrement()) { token("t").right() } },
                    renewal,
                    clock,
                    ServiceTokenTelemetry(meters, ObservationRegistry.NOOP, tokens, clock),
                )

            renewer.start()
            assertTrue(eventually(5.seconds) { tokens.current(clock.instant()) != null })
            renewer.stop()

            val renewals = { outcome: String ->
                meters
                    .find(ServiceTokenTelemetry.RENEWALS)
                    .tag("outcome", outcome)
                    .counter()
                    ?.count()
                    ?: 0.0
            }
            assertEquals(1.0, renewals("unreachable"))
            assertEquals(1.0, renewals("refused"))
            assertTrue(renewals("success") >= 1.0)
            assertTrue(checkNotNull(meters.find(ServiceTokenTelemetry.TTL).gauge()).value() > 0.0)
        }

    @Test
    fun `a token from identity expires its expires_in after it arrived, and an identity that is down is unreachable`() {
        StubTokenEndpoint.start(expiresIn = Duration.ofSeconds(120)).use { identity ->
            val source = AuthorizedClientTokenSource(registration(identity), Duration.ofSeconds(2), clock)
            val before = clock.instant()

            val token = assertIs<Either.Right<ServiceToken>>(source.fetch()).value

            assertTrue(token.receivedAt >= before)
            assertEquals(token.receivedAt + Duration.ofSeconds(120), token.expiresAt)
            identity.stop()
            assertIs<ServiceTokenFailure.Unreachable>(source.fetch().leftOrNull())
        }
    }

    @Test
    fun `a renewal stopped mid-request is neither logged nor counted as a failure`() {
        val asking = CountDownLatch(1)
        val tokens = ServiceTokenCache()
        val meters = SimpleMeterRegistry()
        // As Spring's client does when interrupted: the interrupt comes back as an unreachable identity.
        val interruptible =
            ServiceTokenSource {
                asking.countDown()
                Either
                    .catchOrThrow<InterruptedException, Unit> { CountDownLatch(1).await() }
                    .fold({ ServiceTokenFailure.Unreachable("interrupted").left() }, { token("never").right() })
            }
        val renewer =
            ServiceTokenRenewer(
                tokens,
                interruptible,
                renewal,
                clock,
                ServiceTokenTelemetry(meters, ObservationRegistry.NOOP, tokens, clock),
            )

        renewer.start()
        assertTrue(asking.await(5, TimeUnit.SECONDS))
        renewer.stop()

        assertNull(meters.find(ServiceTokenTelemetry.RENEWALS).counter())
    }

    @Test
    fun `a renewer whose loop died says it no longer runs`() =
        runBlocking<Unit> {
            val renewer = ServiceTokenRenewer(ServiceTokenCache(), { throw NoClassDefFoundError("a broken deployment") }, renewal, clock)

            renewer.start()

            assertTrue(eventually(5.seconds) { !renewer.isRunning }, "The renewer still says it runs")
        }

    @Test
    fun `a second start keeps the one loop`() {
        val asked = AtomicInteger()
        val renewer =
            ServiceTokenRenewer(ServiceTokenCache(), { asked.incrementAndGet().let { token("t").right() } }, TokenRenewal(), clock)

        renewer.start()
        renewer.start()
        assertTrue(runBlocking { eventually(5.seconds) { asked.get() >= 1 } })
        renewer.stop()

        // A one-loop renewer asks once, then waits for the token's renewal time, minutes away.
        assertEquals(1, asked.get())
        assertEquals(false, renewer.isRunning)
    }

    @Test
    fun `a registration whose provider has no token-uri fails with what to set`() {
        val properties =
            OAuth2ClientProperties().apply {
                registration[INTERNAL_REGISTRATION] =
                    OAuth2ClientProperties.Registration().apply {
                        clientId = "svc-test"
                        clientSecret = "secret"
                        authorizationGrantType = "client_credentials"
                        provider = "identity"
                    }
                provider["identity"] = OAuth2ClientProperties.Provider().apply { issuerUri = "http://identity.invalid" }
            }

        val failure = assertFailsWith<IllegalStateException> { internalClientRegistration(properties) }

        assertTrue("spring.security.oauth2.client.provider.identity.token-uri" in failure.message.orEmpty(), failure.message)
    }

    private fun token(value: String) = serviceTokenOf(value, clock.instant(), Duration.ofMinutes(5))

    private fun registration(identity: StubTokenEndpoint) =
        internalClientRegistration(
            OAuth2ClientProperties().apply {
                val properties = identity.properties()
                registration[INTERNAL_REGISTRATION] =
                    OAuth2ClientProperties.Registration().apply {
                        clientId = properties.getValue("spring.security.oauth2.client.registration.internal.client-id")
                        clientSecret = properties.getValue("spring.security.oauth2.client.registration.internal.client-secret")
                        authorizationGrantType = "client_credentials"
                        provider = StubTokenEndpoint.PROVIDER_ID
                    }
                provider[StubTokenEndpoint.PROVIDER_ID] =
                    OAuth2ClientProperties.Provider().apply {
                        tokenUri = identity.tokenUri
                    }
            },
        )
}
