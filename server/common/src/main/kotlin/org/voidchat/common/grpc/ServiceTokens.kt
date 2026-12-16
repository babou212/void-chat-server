package org.voidchat.common.grpc

import org.springframework.security.oauth2.core.OAuth2AccessToken
import java.time.Duration
import java.time.Instant
import java.util.concurrent.atomic.AtomicReference

/**
 * A service token this service got from identity, to call other services with: its [value], when it arrived here and
 * when it stops being used. Both times are on this host's clock: [expiresAt] is [receivedAt] plus the `expires_in` of
 * the token response. The token's own `iat` and `exp` are never read, so a skew between identity's clock and ours
 * changes nothing here.
 */
data class ServiceToken(
    val value: String,
    val receivedAt: Instant,
    val expiresAt: Instant,
) {
    override fun toString(): String = "ServiceToken(receivedAt=$receivedAt, expiresAt=$expiresAt)"
}

/**
 * How service tokens are renewed: no sooner than [minRenewalInterval] after the last one arrived; after a failed
 * attempt, again after [firstRetry], doubling up to [maxRetry]; each request to identity given [requestTimeout] to
 * connect and as much to answer.
 */
data class TokenRenewal(
    val minRenewalInterval: Duration = Duration.ofSeconds(10),
    val firstRetry: Duration = Duration.ofSeconds(1),
    val maxRetry: Duration = Duration.ofSeconds(30),
    val requestTimeout: Duration = Duration.ofSeconds(5),
)

/** A token that arrived at [receivedAt] and is said to expire [expiresIn] later. */
fun serviceTokenOf(
    value: String,
    receivedAt: Instant,
    expiresIn: Duration,
): ServiceToken = ServiceToken(value, receivedAt, receivedAt + expiresIn)

/**
 * The service token in an access token Spring Security read from a token response that arrived at [receivedAt].
 * Spring sets the access token's `issuedAt` to when it read the response and its `expiresAt` to that plus
 * `expires_in`, so their difference is `expires_in`; neither comes from the token itself.
 */
fun serviceTokenOf(
    accessToken: OAuth2AccessToken,
    receivedAt: Instant,
): ServiceToken =
    serviceTokenOf(
        accessToken.tokenValue,
        receivedAt,
        Duration.between(accessToken.issuedAt ?: receivedAt, accessToken.expiresAt ?: receivedAt),
    )

/** When [token] is renewed: halfway through its life, but no sooner than [minInterval] after it arrived. */
fun renewAt(
    token: ServiceToken,
    minInterval: Duration = TokenRenewal().minRenewalInterval,
): Instant = maxOf(token.receivedAt + Duration.between(token.receivedAt, token.expiresAt).dividedBy(2), token.receivedAt + minInterval)

/** Whether calls may carry [token] at [now]: there is one and it has not expired. */
fun usable(
    token: ServiceToken?,
    now: Instant,
): Boolean = token != null && now.isBefore(token.expiresAt)

/** How long to wait after [consecutiveFailures] failed renewals: [first], doubling each time, at most [max]. */
fun retryDelay(
    consecutiveFailures: Int,
    first: Duration = TokenRenewal().firstRetry,
    max: Duration = TokenRenewal().maxRetry,
): Duration =
    if (consecutiveFailures < 1) {
        Duration.ZERO
    } else {
        minOf(first.multipliedBy(1L shl (consecutiveFailures - 1).coerceAtMost(MAX_DOUBLINGS)), max)
    }

/**
 * How long the renewer waits before it asks identity again, at [now], holding [token] (null before the first
 * arrived) after [consecutiveFailures] failed attempts: the retry delay while failing, else until the token's renewal
 * time, and not at all when it has no token.
 */
fun nextAttemptIn(
    token: ServiceToken?,
    now: Instant,
    consecutiveFailures: Int,
    renewal: TokenRenewal,
): Duration =
    when {
        consecutiveFailures > 0 -> retryDelay(consecutiveFailures, renewal.firstRetry, renewal.maxRetry)
        token == null -> Duration.ZERO
        else -> maxOf(Duration.between(now, renewAt(token, renewal.minRenewalInterval)), Duration.ZERO)
    }

/** How long [token] has left at [now]; zero when there is none or it has expired. */
fun timeToLive(
    token: ServiceToken?,
    now: Instant,
): Duration = token?.let { maxOf(Duration.between(now, it.expiresAt), Duration.ZERO) } ?: Duration.ZERO

/** Doubling more often than this would overflow; the cap is reached long before. */
private const val MAX_DOUBLINGS = 30

/**
 * The service token calls carry, read without blocking. [ServiceTokenRenewer] replaces it when a new one arrives and
 * never clears it, so an expired token stays here, unused, until identity answers again.
 */
class ServiceTokenCache {
    private val token = AtomicReference<ServiceToken?>(null)

    /** The token, if it is still usable at [now]. */
    fun current(now: Instant): ServiceToken? = token.get()?.takeIf { usable(it, now) }

    /** The last token that arrived, expired or not. */
    fun latest(): ServiceToken? = token.get()

    /** Replaces the token with [next], which just arrived. */
    fun update(next: ServiceToken) = token.set(next)
}
