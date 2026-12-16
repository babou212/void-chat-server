package org.voidchat.edge

import org.springframework.http.HttpStatus
import org.springframework.http.MediaType
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.web.reactive.server.WebTestClient
import org.voidchat.common.testing.TestInfra
import org.voidchat.common.testing.TestIssuer
import org.voidchat.common.testing.redisUrl
import org.voidchat.protocol.ProblemBody
import org.voidchat.protocol.ProtocolJson
import java.util.UUID
import java.util.concurrent.ThreadLocalRandom
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.assertEquals

/**
 * Points edge at [routes], which replace the whole route table, with the auth host at [authUri], tokens from
 * [TestIssuer.shared], rate limits in [redisUrl] (a test class claims one with [isolatedRedisUrl]), and [settings] on
 * top.
 */
fun registerEdge(
    registry: DynamicPropertyRegistry,
    routes: List<RouteSpec>,
    redisUrl: String,
    authUri: String = routes.first().uri.toString(),
    settings: Map<String, String> = emptyMap(),
) = edgeSettings(routes, redisUrl, authUri, settings).forEach { (name, value) -> registry.add(name) { value } }

/** The settings [registerEdge] registers, for an edge started by hand. */
fun edgeSettings(
    routes: List<RouteSpec>,
    redisUrl: String,
    authUri: String = routes.first().uri.toString(),
    settings: Map<String, String> = emptyMap(),
): Map<String, String> =
    TestIssuer.shared.properties() +
        routeProperties(routes) +
        mapOf("voidchat.edge.auth-uri" to authUri, "voidchat.redis.state.url" to redisUrl) +
        settings

private const val REDIS_DATABASES = 16
private val redisDatabases = AtomicInteger()

/**
 * The shared Redis, in a database no other edge context of this JVM uses: every test sends from loopback, so the
 * per-address buckets of one test class would otherwise run out in the next.
 */
fun isolatedRedisUrl(): String {
    val database = redisDatabases.incrementAndGet()
    check(database < REDIS_DATABASES) { "Redis has $REDIS_DATABASES databases, and edge's tests have used them all" }
    return "${TestInfra.endpoints.redisUrl()}/$database"
}

/** Settings that make loopback a trusted proxy, so a test can send from any address with X-Forwarded-For. */
val TRUSTING_LOOPBACK: Map<String, String> =
    mapOf("voidchat.edge.trusted-proxies[0]" to "127.0.0.0/8", "voidchat.edge.trusted-proxies[1]" to "::1")

/** An address in the benchmarking range 198.18.0.0/15 that no other test uses, to send from with X-Forwarded-For. */
fun newAddress(): String =
    ThreadLocalRandom.current().nextInt(0, 1 shl 17).let {
        "198.${18 + (it shr 16)}.${(it shr 8) and 0xff}.${it and 0xff}"
    }

/** [routes] as indexed properties. Boot replaces a list as a whole, so every field of every route is written. */
fun routeProperties(routes: List<RouteSpec>): Map<String, String> =
    routes
        .withIndex()
        .flatMap { (index, route) ->
            val prefix = "voidchat.edge.routes[$index]"
            listOf("$prefix.id" to route.id, "$prefix.uri" to route.uri.toString()) +
                route.paths.mapIndexed { pathIndex, path -> "$prefix.paths[$pathIndex]" to path } +
                listOfNotNull(route.timeout?.let { "$prefix.timeout" to "${it.toMillis()}ms" })
        }.toMap()

/** The host name of the auth host in tests, as application.yaml sets it. */
const val AUTH_HOST = "auth.localhost"

/** A query that only this request carries, so a test can find it among the requests a stub received. */
fun marker(): String = "probe=${UUID.randomUUID()}"

/** A user id no other test uses: Redis is shared by every test class in the JVM. */
fun newUserId(): Long = ThreadLocalRandom.current().nextLong(1, Long.MAX_VALUE)

/** A valid token with the scope api for [userId]. */
fun tokenFor(userId: Long = newUserId()): String = TestIssuer.shared.token(userId)

/** The first value of response header [name]. */
fun WebTestClient.ResponseSpec.header(name: String): String? = returnResult(String::class.java).responseHeaders.getFirst(name)

/** Expects a problem+json response with [status] and [code], and returns its body. */
fun WebTestClient.ResponseSpec.expectProblem(
    status: HttpStatus,
    code: String,
): ProblemBody {
    val text =
        expectStatus()
            .isEqualTo(status)
            .expectHeader()
            .contentType(MediaType.APPLICATION_PROBLEM_JSON)
            .bodyText()
    val body = ProtocolJson.decodeFromString(ProblemBody.serializer(), text)
    assertEquals(code, body.code, text)
    assertEquals(status.value(), body.status, text)
    return body
}

/** The response body as text. */
fun WebTestClient.ResponseSpec.bodyText(): String =
    expectBody(String::class.java)
        .returnResult()
        .responseBody
        .orEmpty()
