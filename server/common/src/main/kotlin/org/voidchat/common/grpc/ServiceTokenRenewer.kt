package org.voidchat.common.grpc

import arrow.core.Either
import arrow.core.flatMap
import arrow.core.left
import arrow.core.right
import io.micrometer.core.instrument.Counter
import io.micrometer.core.instrument.Gauge
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.composite.CompositeMeterRegistry
import io.micrometer.observation.Observation
import io.micrometer.observation.ObservationRegistry
import kotlinx.coroutines.CoroutineName
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.runInterruptible
import org.slf4j.LoggerFactory
import org.springframework.boot.security.oauth2.client.autoconfigure.OAuth2ClientProperties
import org.springframework.boot.security.oauth2.client.autoconfigure.OAuth2ClientPropertiesMapper
import org.springframework.context.SmartLifecycle
import org.springframework.http.HttpStatusCode
import org.springframework.http.client.JdkClientHttpRequestFactory
import org.springframework.http.converter.FormHttpMessageConverter
import org.springframework.security.oauth2.client.AuthorizedClientServiceOAuth2AuthorizedClientManager
import org.springframework.security.oauth2.client.ClientCredentialsOAuth2AuthorizedClientProvider
import org.springframework.security.oauth2.client.InMemoryOAuth2AuthorizedClientService
import org.springframework.security.oauth2.client.OAuth2AuthorizeRequest
import org.springframework.security.oauth2.client.endpoint.RestClientClientCredentialsTokenResponseClient
import org.springframework.security.oauth2.client.http.OAuth2ErrorResponseErrorHandler
import org.springframework.security.oauth2.client.registration.ClientRegistration
import org.springframework.security.oauth2.client.registration.InMemoryClientRegistrationRepository
import org.springframework.security.oauth2.core.AuthorizationGrantType
import org.springframework.security.oauth2.core.OAuth2AuthorizationException
import org.springframework.security.oauth2.core.http.converter.OAuth2AccessTokenResponseHttpMessageConverter
import org.springframework.web.client.ResourceAccessException
import org.springframework.web.client.RestClient
import java.io.IOException
import java.net.http.HttpClient
import java.time.Clock
import java.time.Duration
import java.util.concurrent.atomic.AtomicReference
import kotlin.coroutines.cancellation.CancellationException
import kotlin.time.toKotlinDuration

/** The client registration a service gets its service tokens with: `spring.security.oauth2.client.registration.internal`. */
const val INTERNAL_REGISTRATION = "internal"

/** Why identity gave no service token. */
sealed interface ServiceTokenFailure {
    /** The metric tag of the failure. */
    val outcome: String

    /** Identity answered with an OAuth2 error, such as `invalid_client`. */
    data class Refused(
        val error: String,
    ) : ServiceTokenFailure {
        override val outcome = "refused"
    }

    /** Identity could not be reached, or its answer could not be read. */
    data class Unreachable(
        val reason: String,
    ) : ServiceTokenFailure {
        override val outcome = "unreachable"
    }

    /** The request failed in a way no outage or refusal explains: a bug in the client's wiring, logged as one. */
    data class Unexpected(
        val reason: String,
    ) : ServiceTokenFailure {
        override val outcome = "error"
    }
}

/** Asks identity for a new service token, blocking. */
fun interface ServiceTokenSource {
    fun fetch(): Either<ServiceTokenFailure, ServiceToken>
}

/**
 * A [ServiceTokenSource] on Spring Security's OAuth2 client: the client credentials grant of [registration], through an
 * [AuthorizedClientServiceOAuth2AuthorizedClientManager]. Spring would hand back the token it already holds until a
 * minute before it expires, so each fetch first forgets it: when to renew is the renewer's call.
 */
class AuthorizedClientTokenSource(
    private val registration: ClientRegistration,
    private val requestTimeout: Duration,
    private val clock: Clock,
) : ServiceTokenSource {
    private val registrations = InMemoryClientRegistrationRepository(registration)
    private val authorizedClients = InMemoryOAuth2AuthorizedClientService(registrations)
    private val manager =
        AuthorizedClientServiceOAuth2AuthorizedClientManager(registrations, authorizedClients).apply {
            setAuthorizedClientProvider(
                ClientCredentialsOAuth2AuthorizedClientProvider().apply {
                    setClock(clock)
                    setAccessTokenResponseClient(
                        RestClientClientCredentialsTokenResponseClient().apply { setRestClient(tokenRestClient(requestTimeout)) },
                    )
                },
            )
        }
    private val request =
        OAuth2AuthorizeRequest
            .withClientRegistrationId(registration.registrationId)
            .principal(registration.clientId)
            .build()

    override fun fetch(): Either<ServiceTokenFailure, ServiceToken> =
        Either
            .catch {
                authorizedClients.removeAuthorizedClient(registration.registrationId, registration.clientId)
                manager.authorize(request)
            }.mapLeft(::tokenFailureOf)
            .flatMap { client ->
                client?.accessToken?.let { serviceTokenOf(it, clock.instant()).right() }
                    ?: ServiceTokenFailure.Refused("no_token").left()
            }

    private companion object {
        /** Spring's own token client, with timeouts: without them a silent identity would hold the renewer forever. */
        fun tokenRestClient(timeout: Duration): RestClient {
            val errors = OAuth2ErrorResponseErrorHandler()
            return RestClient
                .builder()
                .requestFactory(
                    JdkClientHttpRequestFactory(HttpClient.newBuilder().connectTimeout(timeout).build()).apply { setReadTimeout(timeout) },
                ).configureMessageConverters { converters ->
                    converters.addCustomConverter(FormHttpMessageConverter())
                    converters.addCustomConverter(OAuth2AccessTokenResponseHttpMessageConverter())
                }.defaultStatusHandler(
                    HttpStatusCode::isError,
                ) { request, response -> errors.handleError(request.uri, request.method, response) }
                .build()
        }
    }
}

/**
 * The client registration [registrationId] of Boot's OAuth2 client [properties], which must use the client credentials
 * grant. Its provider must name a `token-uri`: with only an `issuer-uri`, building it would ask identity for its
 * metadata, and startup would wait for identity, so that fails at once with what to set.
 */
fun internalClientRegistration(
    properties: OAuth2ClientProperties,
    registrationId: String = INTERNAL_REGISTRATION,
): ClientRegistration {
    val configured =
        checkNotNull(properties.registration[registrationId]) {
            "spring.security.oauth2.client.registration.$registrationId is not configured"
        }
    val providerId = configured.provider ?: registrationId
    val provider = properties.provider[providerId]
    check(!provider?.tokenUri.isNullOrBlank()) {
        "Set spring.security.oauth2.client.provider.$providerId.token-uri for the $registrationId registration: " +
            "without it, startup would wait for identity's metadata"
    }
    // Only this registration and its provider: the others are none of the renewer's business.
    val only =
        OAuth2ClientProperties().apply {
            registration[registrationId] = configured
            provider?.let { this.provider[providerId] = it }
        }
    val registration = OAuth2ClientPropertiesMapper(only).asClientRegistrations().getValue(registrationId)
    check(registration.authorizationGrantType == AuthorizationGrantType.CLIENT_CREDENTIALS) {
        "spring.security.oauth2.client.registration.$registrationId must use the client_credentials grant"
    }
    return registration
}

/**
 * The failure a token request ended with. Pure. Spring reports an identity it could not reach as an OAuth2 error too
 * (`invalid_token_response`), with the I/O failure as its cause. Anything that is neither an I/O failure nor an
 * OAuth2 error is [ServiceTokenFailure.Unexpected]: a bug, not an outage.
 */
fun tokenFailureOf(failure: Throwable): ServiceTokenFailure {
    val unreachable = generateSequence(failure) { it.cause }.take(MAX_CAUSES).any { it is IOException || it is ResourceAccessException }
    val error = (failure as? OAuth2AuthorizationException)?.error?.errorCode
    return when {
        unreachable || error == INVALID_TOKEN_RESPONSE -> ServiceTokenFailure.Unreachable(failure.message ?: failure.javaClass.name)
        error != null -> ServiceTokenFailure.Refused(error)
        else -> ServiceTokenFailure.Unexpected(failure.toString())
    }
}

/** The OAuth2 error Spring reports when it got no readable token response. */
private const val INVALID_TOKEN_RESPONSE = "invalid_token_response"

/** How deep into a failure's causes to look; cause chains can loop. */
private const val MAX_CAUSES = 16

/**
 * Keeps a usable service token in [tokens]: a loop on the IO dispatcher asks [source] for one as soon as it starts,
 * then again when the token is due for renewal ([nextAttemptIn]), and after a failure retries with growing delays.
 * Until a new token arrives the old one stays, so calls go on while identity is down until the token expires.
 *
 * [start] does not wait for identity: a service starts while identity is down, and its calls fail with
 * `UNAVAILABLE` until a token arrives.
 */
class ServiceTokenRenewer(
    private val tokens: ServiceTokenCache,
    private val source: ServiceTokenSource,
    private val renewal: TokenRenewal = TokenRenewal(),
    private val clock: Clock = Clock.systemUTC(),
    private val telemetry: ServiceTokenTelemetry = ServiceTokenTelemetry.noop(tokens, clock),
) : SmartLifecycle {
    private val loop = AtomicReference<Job?>(null)

    /**
     * Starts the loop, once: a second start keeps the first loop. If the loop ever dies of something it cannot catch (a
     * fatal error), it is logged and the renewer no longer says it runs.
     */
    override fun start() {
        val job =
            CoroutineScope(Dispatchers.IO + CoroutineName("service-token-renewer"))
                .launch(start = CoroutineStart.LAZY) { renew(consecutiveFailures = 0) }
        if (loop.compareAndSet(null, job)) {
            job.invokeOnCompletion { cause ->
                if (cause != null && cause !is CancellationException) {
                    log.error("The service token renewer died; calls fail once the current token expires", cause)
                    loop.compareAndSet(job, null)
                }
            }
            job.start()
        }
    }

    override fun stop() {
        loop.getAndSet(null)?.let { job -> runBlocking { job.cancelAndJoin() } }
    }

    override fun isRunning(): Boolean = loop.get() != null

    private tailrec suspend fun renew(consecutiveFailures: Int) {
        delay(nextAttemptIn(tokens.latest(), clock.instant(), consecutiveFailures, renewal).toKotlinDuration())
        val failures =
            telemetry
                .renewal { runInterruptible { source.fetch() } }
                .fold(
                    ifLeft = { failure ->
                        logFailure(failure, consecutiveFailures + 1)
                        consecutiveFailures + 1
                    },
                    ifRight = { token ->
                        tokens.update(token)
                        if (consecutiveFailures > 0) log.info("Got a service token again after {} failed attempts", consecutiveFailures)
                        0
                    },
                )
        renew(failures)
    }

    private fun logFailure(
        failure: ServiceTokenFailure,
        attempt: Int,
    ) {
        val next = retryDelay(attempt, renewal.firstRetry, renewal.maxRetry)
        // The first failure of a run is worth a warning; the retries that follow it, every second or so, are not. A
        // failure nothing explains is a bug, an error every time.
        if (failure is ServiceTokenFailure.Unexpected) {
            log.error("No service token: the request failed unexpectedly ({}), attempt {}; trying again in {}", failure, attempt, next)
        } else if (attempt == 1) {
            log.warn("No service token from identity ({}); trying again in {}", failure, next)
        } else {
            log.debug("No service token from identity, attempt {} ({}); trying again in {}", attempt, failure, next)
        }
    }

    private companion object {
        val log = LoggerFactory.getLogger(ServiceTokenRenewer::class.java)
    }
}

/**
 * Metrics and trace spans of service token renewal:
 *
 * - `voidchat.grpc.token.renewals`, tagged `outcome`: `success`, `refused` (identity answered with an error),
 *   `unreachable` or `error` (a failure nothing explains).
 * - `voidchat.grpc.token.ttl`: seconds the current token has left, zero when there is none.
 * - an observation `voidchat.grpc.token.renewal` around each request to identity.
 */
class ServiceTokenTelemetry(
    private val meters: MeterRegistry,
    private val observations: ObservationRegistry,
    tokens: ServiceTokenCache,
    clock: Clock,
) {
    init {
        Gauge
            .builder(TTL, tokens) { cache -> timeToLive(cache.latest(), clock.instant()).toMillis() / MILLIS_PER_SECOND }
            .description("Time the current service token has left")
            .baseUnit("seconds")
            .register(meters)
    }

    /** Observes [request] and counts its outcome. */
    suspend fun renewal(request: suspend () -> Either<ServiceTokenFailure, ServiceToken>): Either<ServiceTokenFailure, ServiceToken> {
        val observation = Observation.createNotStarted(OBSERVATION, observations).contextualName("service token renewal").start()
        return try {
            request()
                .onLeft { failure ->
                    observation.lowCardinalityKeyValue(OUTCOME, failure.outcome)
                    observation.error(IllegalStateException(failure.toString()))
                }.onRight { observation.lowCardinalityKeyValue(OUTCOME, SUCCESS) }
                .also { result -> counter(result.fold({ it.outcome }, { SUCCESS })).increment() }
        } finally {
            observation.stop()
        }
    }

    private fun counter(outcome: String): Counter =
        Counter
            .builder(RENEWALS)
            .description("Requests for a service token, by outcome")
            .tag(OUTCOME, outcome)
            .register(meters)

    companion object {
        const val RENEWALS = "voidchat.grpc.token.renewals"
        const val TTL = "voidchat.grpc.token.ttl"
        const val OBSERVATION = "voidchat.grpc.token.renewal"
        private const val OUTCOME = "outcome"
        private const val SUCCESS = "success"
        private const val MILLIS_PER_SECOND = 1000.0

        /** Telemetry that records nothing, for a context without a meter or observation registry. */
        fun noop(
            tokens: ServiceTokenCache,
            clock: Clock,
        ): ServiceTokenTelemetry = ServiceTokenTelemetry(CompositeMeterRegistry(), ObservationRegistry.NOOP, tokens, clock)
    }
}
