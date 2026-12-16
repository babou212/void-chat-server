package org.voidchat.edge.ratelimit

import kotlinx.coroutines.reactor.awaitSingleOrNull
import org.springframework.http.HttpHeaders
import org.springframework.http.HttpStatus
import org.springframework.security.core.context.ReactiveSecurityContextHolder
import org.springframework.security.oauth2.jwt.Jwt
import org.springframework.web.server.CoWebFilter
import org.springframework.web.server.CoWebFilterChain
import org.springframework.web.server.ServerWebExchange
import org.voidchat.common.security.parseUserId
import org.voidchat.common.web.Problem
import org.voidchat.common.web.writeProblem
import org.voidchat.edge.EdgeErrorCodes
import org.voidchat.edge.TrustedProxies
import org.voidchat.edge.clientAddress
import org.voidchat.edge.hostKind
import org.voidchat.protocol.Snowflake
import java.util.Locale
import kotlin.math.ceil
import kotlin.time.Duration

/** The limit of the bucket a response describes. */
const val LIMIT_HEADER: String = "X-RateLimit-Limit"

/** The whole requests left in that bucket. */
const val REMAINING_HEADER: String = "X-RateLimit-Remaining"

/** Seconds, with three decimals, until that bucket is full again. */
const val RESET_AFTER_HEADER: String = "X-RateLimit-Reset-After"

/** The name of that bucket: the route's own, or `global` or `public`. */
const val BUCKET_HEADER: String = "X-RateLimit-Bucket"

/** What the limits decided for a request, and which bucket the response describes. */
sealed interface Verdict {
    /** The request goes ahead; the response describes [bucket]'s [decision], or no bucket when it took from none. */
    data class Allowed(
        val bucket: String?,
        val decision: Decision?,
    ) : Verdict

    /** [bucket] refused the request. */
    data class Refused(
        val bucket: String,
        val decision: Decision,
    ) : Verdict
}

/**
 * The [Verdict] on a request that took from the buckets of [taken], in order, stopping at the first refusal. Pure.
 * An allowed request describes the route's own bucket when it has one (the one with the fewest requests left when it
 * has several), or else the global or public one.
 */
fun verdictOf(taken: List<Pair<BucketKey, Decision>>): Verdict {
    val refused = taken.firstOrNull { (_, decision) -> !decision.allowed }
    val named = taken.filter { (key, _) -> key.bucket != GLOBAL_BUCKET && key.bucket != PUBLIC_BUCKET }
    val shown = named.ifEmpty { taken }.minByOrNull { (_, decision) -> decision.remaining }
    return refused?.let { (key, decision) -> Verdict.Refused(key.bucket, decision) } ?: Verdict.Allowed(shown?.first?.bucket, shown?.second)
}

/** The headers that describe [bucket]'s [decision]. Pure. */
fun rateLimitHeaders(
    bucket: String,
    decision: Decision,
): Map<String, List<String>> =
    mapOf(
        LIMIT_HEADER to listOf(decision.limit.toString()),
        REMAINING_HEADER to listOf(decision.remaining.toString()),
        RESET_AFTER_HEADER to listOf(String.format(Locale.ROOT, "%.3f", seconds(decision.resetAfter))),
        BUCKET_HEADER to listOf(bucket),
    )

/**
 * The 429 `rate_limited` problem of a refusal by [bucket]: `retry_after` in seconds (to the millisecond, rounded
 * up), `global` when [bucket] is the user's global one, and the headers: `Retry-After` in whole seconds, rounded
 * up, and the bucket's limit headers. Pure.
 */
fun rateLimited(
    bucket: String,
    decision: Decision,
): Problem =
    Problem(
        status = HttpStatus.TOO_MANY_REQUESTS.value(),
        code = EdgeErrorCodes.RATE_LIMITED,
        detail = "Too many requests for rate limit '$bucket'. Try again after retry_after seconds.",
        headers =
            rateLimitHeaders(
                bucket,
                decision,
            ) + (HttpHeaders.RETRY_AFTER to listOf(ceil(seconds(decision.retryAfter)).toLong().toString())),
        retryAfter = seconds(decision.retryAfter),
        global = bucket == GLOBAL_BUCKET,
    )

/** [duration] in seconds, rounded up to the millisecond. */
private fun seconds(duration: Duration): Double = ceil(duration.inWholeMicroseconds / MICROS_PER_MILLI) / MILLIS_PER_SECOND

private const val MICROS_PER_MILLI = 1_000.0
private const val MILLIS_PER_SECOND = 1_000.0

/**
 * Applies the rate limits to every request that passed the security rules: per address without a token, per user
 * across all routes with one, and the named buckets of the route ([bucketsToTake]). A request takes from its
 * buckets in order and stops at the first that refuses it, which answers 429; otherwise the response carries the
 * limit headers of [verdictOf]'s bucket. It runs in edge's security chain, after authorization, so it knows the user.
 */
class RateLimitWebFilter(
    private val limiter: RateLimiter,
    private val limits: RateLimits,
    private val trusted: TrustedProxies,
    private val authHost: String,
    private val telemetry: RateLimitTelemetry,
) : CoWebFilter() {
    override suspend fun filter(
        exchange: ServerWebExchange,
        chain: CoWebFilterChain,
    ) {
        val request =
            LimitedRequest(
                exchange.hostKind(authHost),
                exchange.request.method,
                exchange.request.path.value(),
                currentUser(),
                exchange.clientAddress(trusted),
            )
        when (val verdict = verdictOf(takeInOrder(bucketsToTake(request, limits), emptyList()))) {
            is Verdict.Refused -> {
                telemetry.refused(verdict.bucket)
                exchange.writeProblem(rateLimited(verdict.bucket, verdict.decision)).awaitSingleOrNull()
            }
            is Verdict.Allowed -> {
                if (verdict.bucket != null && verdict.decision != null) {
                    rateLimitHeaders(verdict.bucket, verdict.decision).forEach { (name, values) ->
                        exchange.response.headers.put(name, values)
                    }
                }
                chain.filter(exchange)
            }
        }
    }

    /** Takes from [buckets] in order until one refuses: the decisions so far, the refusal last. */
    private tailrec suspend fun takeInOrder(
        buckets: List<BucketKey>,
        taken: List<Pair<BucketKey, Decision>>,
    ): List<Pair<BucketKey, Decision>> {
        val bucket = buckets.firstOrNull() ?: return taken
        val decision = limiter.take(bucket.key, bucket.rate)
        val all = taken + (bucket to decision)
        return if (decision.allowed) takeInOrder(buckets.drop(1), all) else all
    }
}

/** The user of the request's verified token, or null when it has none. */
private suspend fun currentUser(): Snowflake? =
    (
        ReactiveSecurityContextHolder
            .getContext()
            .awaitSingleOrNull()
            ?.authentication
            ?.principal as? Jwt
    )?.let { parseUserId(it.subject).getOrNull() }
