package org.voidchat.edge.ratelimit

import kotlinx.coroutines.reactor.awaitSingle
import kotlinx.coroutines.reactor.awaitSingleOrNull
import kotlinx.coroutines.reactor.mono
import org.springframework.http.HttpHeaders
import org.springframework.security.core.AuthenticationException
import org.springframework.security.oauth2.core.OAuth2AuthenticationException
import org.springframework.security.oauth2.jwt.JwtValidationException
import org.springframework.security.web.server.ServerAuthenticationEntryPoint
import org.springframework.security.web.server.util.matcher.ServerWebExchangeMatcher
import org.springframework.web.server.CoWebFilter
import org.springframework.web.server.CoWebFilterChain
import org.springframework.web.server.ServerWebExchange
import org.voidchat.common.web.writeProblem
import org.voidchat.edge.TrustedProxies
import org.voidchat.edge.clientAddress
import reactor.core.publisher.Mono

/**
 * Turns away, before authentication, a request whose address has used up its refused tokens ([INVALID_TOKEN_BUCKET],
 * 30 a minute): 429 `rate_limited`, without decoding the token, so made-up tokens and key ids cost edge nothing and
 * cannot make it fetch the key set. It only looks ([RateLimiter.peek]); [CountingEntryPoint] takes. It applies to
 * requests whose token edge would read: those with a bearer token, unless [open] matches them. While the bucket is
 * empty every such request waits, valid token or not; only tokens that fail before their claims are checked fill it.
 */
class InvalidTokenWebFilter(
    private val limiter: RateLimiter,
    private val limits: RateLimits,
    private val trusted: TrustedProxies,
    private val open: ServerWebExchangeMatcher,
    private val telemetry: RateLimitTelemetry,
) : CoWebFilter() {
    override suspend fun filter(
        exchange: ServerWebExchange,
        chain: CoWebFilterChain,
    ) {
        val bucket = invalidTokenBucket(exchange.clientAddress(trusted), limits)
        val refusal = if (readsToken(exchange)) limiter.peek(bucket.key, bucket.rate).takeUnless { it.allowed } else null
        if (refusal == null) {
            chain.filter(exchange)
        } else {
            telemetry.refused(bucket.bucket)
            exchange.writeProblem(rateLimited(bucket.bucket, refusal)).awaitSingleOrNull()
        }
    }

    private suspend fun readsToken(exchange: ServerWebExchange): Boolean =
        hasBearerToken(exchange.request.headers) && !open.matches(exchange).awaitSingle().isMatch
}

/** True when [headers] carry a bearer token, which edge reads unless the route is open. Pure. */
fun hasBearerToken(headers: HttpHeaders): Boolean =
    headers.getFirst(HttpHeaders.AUTHORIZATION)?.startsWith(BEARER_PREFIX, ignoreCase = true) == true

/**
 * True when a refused bearer token counts against its address ([INVALID_TOKEN_BUCKET]): it failed before its claims
 * were checked, being malformed, badly signed or signed with an unknown key id. That is what guessing looks like, and
 * what could make edge fetch the key set. Pure.
 *
 * A token whose signature verifies but whose claims do not (expired, another issuer or audience, a subject that is no
 * user id) is refused without counting: apps send stale tokens all the time, and many share one address behind a
 * carrier's or an office's NAT. The framework reports those as a [JwtValidationException].
 */
fun countsAgainstAddress(error: AuthenticationException): Boolean =
    error is OAuth2AuthenticationException &&
        generateSequence<Throwable>(error) { it.cause }.take(MAX_CAUSES).none { it is JwtValidationException }

/**
 * The entry point for failed authentication: takes a token from the address's [INVALID_TOKEN_BUCKET] when a bearer
 * token was refused and [countsAgainstAddress], then answers as [delegate] does.
 */
class CountingEntryPoint(
    private val delegate: ServerAuthenticationEntryPoint,
    private val limiter: RateLimiter,
    private val limits: RateLimits,
    private val trusted: TrustedProxies,
) : ServerAuthenticationEntryPoint {
    override fun commence(
        exchange: ServerWebExchange,
        ex: AuthenticationException,
    ): Mono<Void> =
        if (countsAgainstAddress(ex)) {
            val bucket = invalidTokenBucket(exchange.clientAddress(trusted), limits)
            mono { limiter.take(bucket.key, bucket.rate) }.then(Mono.defer { delegate.commence(exchange, ex) })
        } else {
            delegate.commence(exchange, ex)
        }
}

private const val BEARER_PREFIX = "Bearer "

/** How deep [countsAgainstAddress] looks into causes, so a cause cycle cannot loop. */
private const val MAX_CAUSES = 16
