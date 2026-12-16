package org.voidchat.edge.ratelimit

import arrow.core.getOrElse
import arrow.core.nonEmptyListOf
import org.springframework.http.HttpMethod
import org.voidchat.edge.HostKind
import org.voidchat.protocol.Snowflake
import java.net.InetAddress
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.hours
import kotlin.time.Duration.Companion.minutes
import kotlin.time.Duration.Companion.seconds

class BucketsTest {
    private val user = Snowflake(42)
    private val address: InetAddress = InetAddress.ofLiteral("203.0.113.9")

    private val send =
        BucketSpec(
            name = "messages.send",
            key = KeyKind.USER_AND_VARIABLE,
            variable = "channel",
            rate = Rate(5, 5.seconds),
            method = HttpMethod.POST,
            path = "/api/v1/channels/{channel}/messages",
        )
    private val login =
        BucketSpec(
            name = "auth.login",
            key = KeyKind.ADDRESS,
            rate = Rate(5, 1.minutes),
            host = HostKind.AUTH,
            method = HttpMethod.POST,
            path = "/login",
        )
    private val register =
        BucketSpec(
            name = "auth.register",
            key = KeyKind.ADDRESS,
            rate = Rate(3, 1.hours),
            method = HttpMethod.POST,
            path = "/api/v1/auth/register",
        )
    private val pins =
        BucketSpec(
            name = "pins",
            key = KeyKind.USER,
            rate = Rate(10, 1.minutes),
            method = HttpMethod.PUT,
            path = "/api/v1/channels/*/pins/*",
        )
    private val specs = listOf(send, login, register, pins)

    private val properties =
        RateLimitProperties(
            globalPerUser = Rate(50, 1.seconds),
            publicPerAddress = Rate(120, 1.minutes),
            invalidToken = Rate(30, 1.minutes),
            buckets = specs,
        )

    private val limits: RateLimits = rateLimitsOf(properties).getOrElse { error("The starting buckets are invalid: $it") }

    private val buckets: List<Bucket> = limits.buckets

    private fun request(
        path: String,
        method: HttpMethod = HttpMethod.POST,
        host: HostKind = HostKind.API,
        user: Snowflake? = this.user,
        address: InetAddress = this.address,
    ) = LimitedRequest(host, method, path, user, address)

    @Test
    fun `a send's bucket is the user's in that channel`() {
        assertEquals(
            listOf(BucketKey("messages.send", "rl:messages.send:42:1", send.rate)),
            bucketsFor(request("/api/v1/channels/1/messages"), buckets),
        )
    }

    @Test
    fun `a trailing slash, a leading zero, an encoded digit or another case is the same bucket`() {
        val expected = bucketsFor(request("/api/v1/channels/1/messages"), buckets)

        listOf(
            "/api/v1/channels/1/messages/",
            "/api/v1/channels/1/messages//",
            "/api/v1/channels/001/messages",
            "/api/v1/channels/%31/messages",
            "/API/v1/Channels/1/MESSAGES",
        ).forEach { path -> assertEquals(expected, bucketsFor(request(path), buckets), path) }
    }

    @Test
    fun `a numeric path variable is keyed on the number a service reads from it`() {
        val seven = bucketsFor(request("/api/v1/channels/7/messages"), buckets)

        listOf(
            "+7",
            "0007",
            "+007",
            // Arabic-Indic and full-width sevens: Long.parseLong and Kotlin's toLong read them as 7.
            "%D9%A7",
            "%EF%BC%97",
            // Spring's conversion of a Long path variable reads hex.
            "0x7",
            "0X07",
            "%237",
        ).forEach { variable -> assertEquals(seven, bucketsFor(request("/api/v1/channels/$variable/messages"), buckets), variable) }
        assertEquals(listOf("rl:messages.send:42:7"), seven.map { it.key })
    }

    @Test
    fun `a path variable that is no number is keyed as it is`() {
        assertEquals(
            listOf("rl:messages.send:42:general", "rl:messages.send:42:7a"),
            listOf("general", "7a").flatMap { bucketsFor(request("/api/v1/channels/$it/messages"), buckets) }.map { it.key },
        )
    }

    @Test
    fun `another channel or another user is another bucket`() {
        assertEquals("rl:messages.send:42:2", bucketsFor(request("/api/v1/channels/2/messages"), buckets).single().key)
        assertEquals("rl:messages.send:7:1", bucketsFor(request("/api/v1/channels/1/messages", user = Snowflake(7)), buckets).single().key)
    }

    @Test
    fun `the method must match`() {
        assertTrue(bucketsFor(request("/api/v1/channels/1/messages", method = HttpMethod.GET), buckets).isEmpty())
    }

    @Test
    fun `auth host buckets do not match on the API host, nor API buckets on the auth host`() {
        assertTrue(bucketsFor(request("/login"), buckets).isEmpty())
        assertEquals(listOf("rl:auth.login:203.0.113.9"), bucketsFor(request("/login", host = HostKind.AUTH), buckets).map { it.key })
        assertTrue(bucketsFor(request("/api/v1/auth/register", host = HostKind.AUTH), buckets).isEmpty())
    }

    @Test
    fun `a user bucket is keyed by user alone, and needs one`() {
        assertEquals(
            listOf("rl:pins:42"),
            bucketsFor(request("/api/v1/channels/1/pins/9", method = HttpMethod.PUT), buckets).map { it.key },
        )
        assertTrue(bucketsFor(request("/api/v1/channels/1/pins/9", method = HttpMethod.PUT, user = null), buckets).isEmpty())
        assertTrue(bucketsFor(request("/api/v1/channels/1/messages", user = null), buckets).isEmpty())
    }

    @Test
    fun `IPv6 clients are keyed by their 64-bit prefix`() {
        val one = bucketsFor(request("/login", host = HostKind.AUTH, address = InetAddress.ofLiteral("2001:db8:1:2::1")), buckets)
        val two = bucketsFor(request("/login", host = HostKind.AUTH, address = InetAddress.ofLiteral("2001:db8:1:2:ffff::9")), buckets)

        assertEquals(listOf("rl:auth.login:2001:db8:1:2::/64"), one.map { it.key })
        assertEquals(one, two)
    }

    @Test
    fun `a signed-in user takes the global bucket, then the route's`() {
        assertEquals(
            listOf("rl:global:42", "rl:messages.send:42:1"),
            bucketsToTake(request("/api/v1/channels/1/messages"), limits).map { it.key },
        )
        assertEquals(
            listOf(BucketKey(GLOBAL_BUCKET, "rl:global:42", limits.globalPerUser)),
            bucketsToTake(request("/api/v1/users/@me", HttpMethod.GET), limits),
        )
    }

    @Test
    fun `an anonymous request takes its route's address bucket, or else the public one`() {
        assertEquals(
            listOf("rl:auth.register:203.0.113.9"),
            bucketsToTake(request("/api/v1/auth/register", user = null), limits).map { it.key },
        )
        assertEquals(
            listOf(BucketKey(PUBLIC_BUCKET, "rl:public:203.0.113.9", limits.publicPerAddress)),
            bucketsToTake(request("/api/v1/invites/abc", HttpMethod.GET, user = null), limits),
        )
        assertEquals(
            listOf("rl:public:203.0.113.9"),
            bucketsToTake(request("/api/v1/channels/1/messages", user = null), limits).map { it.key },
        )
    }

    @Test
    fun `the invalid-token bucket is the address's`() {
        assertEquals(
            BucketKey(INVALID_TOKEN_BUCKET, "rl:auth.invalid-token:203.0.113.9", limits.invalidToken),
            invalidTokenBucket(address, limits),
        )
    }

    @Test
    fun `the starting buckets are valid, each with its path parsed`() {
        assertEquals(specs, buckets.map { it.spec })
        assertEquals(specs.map { it.path }, buckets.map { it.pattern.patternString })
    }

    @Test
    fun `validateBuckets reports every mistake at once`() {
        val mistakes =
            listOf(
                send,
                send.copy(rate = Rate(1, 1.seconds)),
                register.copy(name = GLOBAL_BUCKET),
                send.copy(name = "no-variable", variable = null),
                send.copy(name = "wrong-variable", variable = "guild"),
                login.copy(name = "stray-variable", variable = "channel"),
                login.copy(name = "relative", path = "login"),
                login.copy(name = "broken", path = "/x/{unclosed"),
            )

        val problems = validateBuckets(mistakes).leftOrNull().orEmpty()

        assertEquals(
            listOf(
                BucketProblem.DuplicateName("messages.send"),
                BucketProblem.ReservedName(GLOBAL_BUCKET),
                BucketProblem.MissingVariable("no-variable"),
                BucketProblem.UnknownVariable("wrong-variable", "guild"),
                BucketProblem.StrayVariable("stray-variable", KeyKind.ADDRESS),
                BucketProblem.NotAbsolutePath("relative", "login"),
            ),
            problems.filterNot { it is BucketProblem.InvalidPath },
        )
        val invalid = problems.filterIsInstance<BucketProblem.InvalidPath>().single()
        assertEquals("broken" to "/x/{unclosed", invalid.bucket to invalid.path)
        assertTrue(invalid.reason.isNotBlank())
    }

    @Test
    fun `describe names every problem for the startup failure`() {
        val text = describe(nonEmptyListOf(BucketProblem.DuplicateName("a"), BucketProblem.UnknownVariable("b", "guild")))

        assertTrue("more than one bucket is called a" in text, text)
        assertTrue("bucket b names variable guild" in text, text)
    }
}
