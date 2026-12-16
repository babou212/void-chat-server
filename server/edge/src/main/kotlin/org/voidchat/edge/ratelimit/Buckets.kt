package org.voidchat.edge.ratelimit

import arrow.core.Either
import arrow.core.EitherNel
import arrow.core.NonEmptyList
import arrow.core.left
import arrow.core.nonEmptyListOf
import arrow.core.right
import arrow.core.toNonEmptyListOrNull
import org.springframework.http.HttpMethod
import org.springframework.http.server.PathContainer
import org.springframework.util.NumberUtils
import org.springframework.web.util.pattern.PathPattern
import org.springframework.web.util.pattern.PathPatternParser
import org.springframework.web.util.pattern.PatternParseException
import org.voidchat.edge.HostKind
import org.voidchat.protocol.Snowflake
import java.net.Inet6Address
import java.net.InetAddress

/** The bucket of every signed-in user, across all routes. A refusal from it is `global: true`. */
const val GLOBAL_BUCKET: String = "global"

/** The bucket of every address whose request has no token and no bucket of its own. */
const val PUBLIC_BUCKET: String = "public"

/** The bucket of every address that sends tokens edge refuses. */
const val INVALID_TOKEN_BUCKET: String = "auth.invalid-token"

/** What a bucket counts: requests per address, per user, or per user and value of a path variable. */
enum class KeyKind { ADDRESS, USER, USER_AND_VARIABLE }

/** What a rate limit needs of a request: where it went, who sent it ([user], null without a token) and from where. */
data class LimitedRequest(
    val host: HostKind,
    val method: HttpMethod,
    val path: String,
    val user: Snowflake?,
    val address: InetAddress,
)

/**
 * A named bucket as configured: requests with [method] to [path] (a Spring path pattern) on [host], at most [rate],
 * counted per [key]. With [KeyKind.USER_AND_VARIABLE], the path variable [variable] is part of the key, as `channel`
 * is in `messages.send`: five sends per 5 s per user and channel. [validateBuckets] turns specs into [Bucket]s.
 */
data class BucketSpec(
    val name: String,
    val key: KeyKind,
    val variable: String? = null,
    val rate: Rate,
    val host: HostKind = HostKind.API,
    val method: HttpMethod,
    val path: String,
)

/** A named bucket that [validateBuckets] accepted: its [spec] and its path, parsed once as [pattern]. */
data class Bucket(
    val spec: BucketSpec,
    val pattern: PathPattern,
)

/** Why a set of buckets cannot be used. edge refuses to start on any of these. */
sealed interface BucketProblem {
    /** More than one bucket is called [name]. */
    data class DuplicateName(
        val name: String,
    ) : BucketProblem

    /** [name] is one of edge's own buckets ([GLOBAL_BUCKET], [PUBLIC_BUCKET], [INVALID_TOKEN_BUCKET]). */
    data class ReservedName(
        val name: String,
    ) : BucketProblem

    /** [bucket]'s [path] does not start with a slash. */
    data class NotAbsolutePath(
        val bucket: String,
        val path: String,
    ) : BucketProblem

    /** [bucket]'s [path] is not a valid path pattern, for the parser's [reason]. */
    data class InvalidPath(
        val bucket: String,
        val path: String,
        val reason: String,
    ) : BucketProblem

    /** [bucket] is keyed by a path variable but names none. */
    data class MissingVariable(
        val bucket: String,
    ) : BucketProblem

    /** [bucket] names [variable], which its path does not have. */
    data class UnknownVariable(
        val bucket: String,
        val variable: String,
    ) : BucketProblem

    /** [bucket] names a variable, but its [key] uses none. */
    data class StrayVariable(
        val bucket: String,
        val key: KeyKind,
    ) : BucketProblem
}

/** One bucket a request takes from: the bucket's name, its Redis key `rl:<bucket>:<key>`, and its rate. */
data class BucketKey(
    val bucket: String,
    val key: String,
    val rate: Rate,
)

/**
 * The rate limits of `voidchat.edge.rate-limits`, as configured: [globalPerUser] for every signed-in user,
 * [publicPerAddress] for anonymous requests without a bucket of their own, [invalidToken] per address for refused
 * tokens, and the named [buckets]. [rateLimitsOf] validates them.
 */
data class RateLimitProperties(
    val globalPerUser: Rate,
    val publicPerAddress: Rate,
    val invalidToken: Rate,
    val buckets: List<BucketSpec> = emptyList(),
)

/** The rate limits edge applies: [RateLimitProperties] once [validateBuckets] has accepted its named [buckets]. */
data class RateLimits(
    val globalPerUser: Rate,
    val publicPerAddress: Rate,
    val invalidToken: Rate,
    val buckets: List<Bucket> = emptyList(),
)

/** [properties] as the [RateLimits] edge applies, or every problem of its named buckets. Pure. */
fun rateLimitsOf(properties: RateLimitProperties): EitherNel<BucketProblem, RateLimits> =
    validateBuckets(properties.buckets).map { buckets ->
        RateLimits(properties.globalPerUser, properties.publicPerAddress, properties.invalidToken, buckets)
    }

/**
 * The named [buckets] that [request] takes from. Pure. The path is matched without its trailing slashes and without
 * regard to case, and a numeric path variable is keyed on the number a service reads from it ([canonicalVariable]), so
 * variants of one address share one bucket. A bucket keyed by user does not apply to a request without one.
 */
fun bucketsFor(
    request: LimitedRequest,
    buckets: List<Bucket>,
): List<BucketKey> {
    val path = PathContainer.parsePath(request.path.trimEnd('/').ifEmpty { "/" })
    return buckets
        .filter { it.spec.host == request.host && it.spec.method == request.method }
        .mapNotNull { bucket -> bucket.pattern.matchAndExtract(path)?.let { match -> keyOf(bucket.spec, request, match.uriVariables) } }
}

/**
 * Every bucket [request] takes from, in order. Pure. A signed-in user takes from [GLOBAL_BUCKET], then from the
 * route's buckets. An anonymous request takes from the route's buckets, or from [PUBLIC_BUCKET] when the route has
 * none: a route's own address limit, such as the token endpoint's 600 a minute, replaces the public one.
 */
fun bucketsToTake(
    request: LimitedRequest,
    limits: RateLimits,
): List<BucketKey> {
    val named = bucketsFor(request, limits.buckets)
    return when (val user = request.user) {
        null ->
            named.ifEmpty {
                listOf(
                    BucketKey(PUBLIC_BUCKET, redisKey(PUBLIC_BUCKET, addressKey(request.address)), limits.publicPerAddress),
                )
            }
        else -> listOf(BucketKey(GLOBAL_BUCKET, redisKey(GLOBAL_BUCKET, user.value.toString()), limits.globalPerUser)) + named
    }
}

/** The bucket a refused token from [address] counts against. Pure. */
fun invalidTokenBucket(
    address: InetAddress,
    limits: RateLimits,
): BucketKey = BucketKey(INVALID_TOKEN_BUCKET, redisKey(INVALID_TOKEN_BUCKET, addressKey(address)), limits.invalidToken)

/**
 * [specs] as [Bucket]s if they make a valid set, or every mistake: a name used twice or reserved, a path that is not an
 * absolute path pattern, and a variable that is missing, not in the path, or set on a bucket whose key has none. Pure.
 */
fun validateBuckets(specs: List<BucketSpec>): EitherNel<BucketProblem, List<Bucket>> {
    val duplicates =
        specs
            .groupBy { it.name }
            .filterValues { it.size > 1 }
            .keys
            .map(BucketProblem::DuplicateName)
    val reserved = specs.map { it.name }.filter { it in RESERVED_NAMES }.map(BucketProblem::ReservedName)
    val checked = specs.map(::bucketOf)
    val problems = duplicates + reserved + checked.flatMap { it.leftOrNull().orEmpty() }
    return problems.toNonEmptyListOrNull()?.left() ?: checked.mapNotNull { it.getOrNull() }.right()
}

/** [problems] as one message, for the startup failure. */
fun describe(problems: NonEmptyList<BucketProblem>): String =
    problems.joinToString(prefix = "voidchat.edge.rate-limits.buckets are not usable:\n", separator = "\n") { problem ->
        "  - " +
            when (problem) {
                is BucketProblem.DuplicateName -> "more than one bucket is called ${problem.name}"
                is BucketProblem.ReservedName -> "${problem.name} is the name of one of edge's own buckets"
                is BucketProblem.NotAbsolutePath -> "bucket ${problem.bucket} has path ${problem.path}, which does not start with /"
                is BucketProblem.InvalidPath ->
                    "bucket ${problem.bucket} has path ${problem.path}, which is not a valid path pattern: ${problem.reason}"
                is BucketProblem.MissingVariable -> "bucket ${problem.bucket} is keyed by a path variable but names none"
                is BucketProblem.UnknownVariable ->
                    "bucket ${problem.bucket} names variable ${problem.variable}, which its path does not have"
                is BucketProblem.StrayVariable -> "bucket ${problem.bucket} names a variable, but its key ${problem.key} uses none"
            }
    }

/** [spec] as a [Bucket], with its path parsed, or every problem of its own. */
private fun bucketOf(spec: BucketSpec): EitherNel<BucketProblem, Bucket> {
    val pattern =
        if (spec.path.startsWith('/')) {
            parsePattern(spec.path).mapLeft { reason -> BucketProblem.InvalidPath(spec.name, spec.path, reason) }
        } else {
            BucketProblem.NotAbsolutePath(spec.name, spec.path).left()
        }
    val variables = PATH_VARIABLE.findAll(spec.path).map { match -> match.groupValues[1] }.toSet()
    val problems =
        listOfNotNull(
            pattern.leftOrNull(),
            BucketProblem.MissingVariable(spec.name).takeIf { spec.key == KeyKind.USER_AND_VARIABLE && spec.variable == null },
            spec.variable
                ?.takeIf { pattern.isRight() && spec.key == KeyKind.USER_AND_VARIABLE && it !in variables }
                ?.let { BucketProblem.UnknownVariable(spec.name, it) },
            BucketProblem.StrayVariable(spec.name, spec.key).takeIf { spec.key != KeyKind.USER_AND_VARIABLE && spec.variable != null },
        )
    return problems.toNonEmptyListOrNull()?.left() ?: pattern.map { Bucket(spec, it) }.mapLeft { nonEmptyListOf(it) }
}

/** [path] parsed as a bucket path, or the parser's reason it is not one. */
private fun parsePattern(path: String): Either<String, PathPattern> =
    Either
        .catchOrThrow<PatternParseException, PathPattern> { BUCKET_PATHS.parse(path) }
        .mapLeft { it.message ?: it.javaClass.name }

private fun keyOf(
    spec: BucketSpec,
    request: LimitedRequest,
    variables: Map<String, String>,
): BucketKey? {
    val key =
        when (spec.key) {
            KeyKind.ADDRESS -> addressKey(request.address)
            KeyKind.USER -> request.user?.value?.toString()
            KeyKind.USER_AND_VARIABLE ->
                request.user?.let { user -> variables[spec.variable]?.let { "${user.value}:${canonicalVariable(it)}" } }
        }
    return key?.let { BucketKey(spec.name, redisKey(spec.name, it), spec.rate) }
}

/**
 * A path variable as a service reads it: a number as the long it is, anything else as it is. Pure. Spring's conversion
 * of a `Long` path variable takes a sign, leading zeros, decimal digits of any script and hex (`0x`, `#`), and
 * Kotlin's `toLong()` reads every decimal form the same, so `+7`, `007`, `٧` and `0x7` all share channel 7's bucket.
 */
fun canonicalVariable(value: String): String =
    Either
        .catchOrThrow<NumberFormatException, Long> { NumberUtils.parseNumber(value, Long::class.javaObjectType) }
        .fold({ value }, Long::toString)

/**
 * The key of an address: an IPv4 address as written, an IPv6 one as its 64-bit prefix, which a single client
 * usually holds whole and could otherwise walk through.
 */
fun addressKey(address: InetAddress): String =
    when (address) {
        is Inet6Address ->
            address.address
                .take(IPV6_PREFIX_BYTES)
                .chunked(2) { (high, low) ->
                    "%x".format(
                        ((high.toInt() and 0xff) shl 8) or (low.toInt() and 0xff),
                    )
                }.joinToString(":") +
                "::/64"
        else -> address.hostAddress
    }

private fun redisKey(
    bucket: String,
    key: String,
): String = "rl:$bucket:$key"

private const val IPV6_PREFIX_BYTES = 8
private val RESERVED_NAMES = setOf(GLOBAL_BUCKET, PUBLIC_BUCKET, INVALID_TOKEN_BUCKET)
private val PATH_VARIABLE = Regex("""\{\*?([^}:]+)(?::[^}]*)?}""")

/** Bucket paths match without regard to case, so `/Channels/1/messages` is `/channels/1/messages`. */
private val BUCKET_PATHS: PathPatternParser = PathPatternParser().apply { isCaseSensitive = false }
