package org.voidchat.common.testing

import com.sun.net.httpserver.HttpExchange
import com.sun.net.httpserver.HttpServer
import org.springframework.test.context.DynamicPropertyRegistry
import java.net.InetAddress
import java.net.InetSocketAddress
import java.time.Duration
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference

/**
 * Identity's token endpoint for tests of gRPC clients, until identity issues service tokens (VOID-019): it answers
 * every client credentials request at [TOKEN_PATH] with a service token signed by [issuer] for [clientId], and says it
 * expires in [expiresIn]. It counts the requests it answers, and can be stopped and started again on the same port,
 * to play an identity outage.
 *
 * ```
 * companion object {
 *     private val identity = StubTokenEndpoint.start(expiresIn = Duration.ofSeconds(2))
 *
 *     @DynamicPropertySource
 *     @JvmStatic
 *     fun client(registry: DynamicPropertyRegistry) = identity.register(registry)
 * }
 * ```
 *
 * The one other deliberately mutable fixture besides [SteppingClock]: the server it runs and the requests it counted.
 */
class StubTokenEndpoint private constructor(
    private val issuer: TestIssuer,
    private val clientId: String,
    private val scopes: List<String>,
    private val expiresIn: Duration,
) : AutoCloseable {
    private val answered = AtomicInteger()

    // Started on a free port, which a restart binds again.
    private val server = AtomicReference<HttpServer?>(serve(port = 0))
    private val port: Int = checkNotNull(server.get()).address.port

    /** Where clients ask for tokens. */
    val tokenUri: String = "http://${InetAddress.getLoopbackAddress().hostAddress}:$port$TOKEN_PATH"

    /** How many token requests it has answered. */
    fun requests(): Int = answered.get()

    /** Starts answering again, on the same port; does nothing if it already runs. */
    fun start() {
        server.updateAndGet { running -> running ?: serve(port) }
    }

    /** Stops answering: clients' connections are refused until [start]. */
    fun stop() {
        server.getAndSet(null)?.stop(0)
    }

    override fun close() = stop()

    /**
     * The OAuth2 client properties of a service that gets its tokens here: registration [registrationId] with
     * [clientId] and the client credentials grant, at provider `identity`.
     */
    fun properties(registrationId: String = REGISTRATION_ID): Map<String, String> =
        mapOf(
            "spring.security.oauth2.client.registration.$registrationId.client-id" to clientId,
            "spring.security.oauth2.client.registration.$registrationId.client-secret" to CLIENT_SECRET,
            "spring.security.oauth2.client.registration.$registrationId.authorization-grant-type" to "client_credentials",
            "spring.security.oauth2.client.registration.$registrationId.scope" to scopes.joinToString(","),
            "spring.security.oauth2.client.registration.$registrationId.provider" to PROVIDER_ID,
            "spring.security.oauth2.client.provider.$PROVIDER_ID.token-uri" to tokenUri,
        )

    /** Adds [properties] to a Spring test's `@DynamicPropertySource`. */
    fun register(registry: DynamicPropertyRegistry) = properties().forEach { (name, value) -> registry.add(name) { value } }

    private fun serve(port: Int): HttpServer =
        HttpServer.create(InetSocketAddress(InetAddress.getLoopbackAddress(), port), 0).apply {
            createContext(TOKEN_PATH) { exchange -> exchange.use { answer(it) } }
            start()
        }

    private fun answer(exchange: HttpExchange) {
        val form = exchange.requestBody.readAllBytes().decodeToString()
        if ("grant_type=client_credentials" !in form.split('&')) {
            exchange.respond(HTTP_BAD_REQUEST, """{"error":"unsupported_grant_type"}""")
        } else {
            answered.incrementAndGet()
            val token = issuer.serviceToken(clientId, scopes)
            exchange.respond(
                HTTP_OK,
                """{"access_token":"$token","token_type":"Bearer","expires_in":${expiresIn.seconds},"scope":"${scopes.joinToString(
                    " ",
                )}"}""",
            )
        }
    }

    private fun HttpExchange.respond(
        status: Int,
        json: String,
    ) {
        val body = json.encodeToByteArray()
        responseHeaders.add("Content-Type", "application/json")
        responseHeaders.add("Cache-Control", "no-store")
        sendResponseHeaders(status, body.size.toLong())
        responseBody.use { it.write(body) }
    }

    companion object {
        /** The path of the token endpoint, as identity serves it. */
        const val TOKEN_PATH = "/oauth2/token"

        /** The client registration the gRPC chassis uses. */
        const val REGISTRATION_ID = "internal"

        /** The provider name in the client properties. */
        const val PROVIDER_ID = "identity"

        private const val CLIENT_SECRET = "test-secret"
        private const val HTTP_OK = 200
        private const val HTTP_BAD_REQUEST = 400

        /**
         * Starts an endpoint on a free loopback port that hands out tokens for [clientId] with [scopes], signed by
         * [issuer], said to expire in [expiresIn] (whole seconds, as `expires_in` is).
         */
        fun start(
            expiresIn: Duration = Duration.ofHours(1),
            clientId: String = "svc-test",
            scopes: List<String> = listOf("internal"),
            issuer: TestIssuer = TestIssuer.shared,
        ): StubTokenEndpoint = StubTokenEndpoint(issuer, clientId, scopes, expiresIn)
    }
}
