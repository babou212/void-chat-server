package org.voidchat.common.testing

import com.nimbusds.jose.JWSAlgorithm
import com.nimbusds.jose.jwk.JWKSet
import com.nimbusds.jose.jwk.KeyUse
import com.nimbusds.jose.jwk.RSAKey
import com.nimbusds.jose.jwk.gen.RSAKeyGenerator
import com.nimbusds.jose.jwk.source.ImmutableJWKSet
import com.sun.net.httpserver.HttpExchange
import com.sun.net.httpserver.HttpServer
import org.springframework.security.oauth2.jose.jws.SignatureAlgorithm
import org.springframework.security.oauth2.jwt.JwsHeader
import org.springframework.security.oauth2.jwt.JwtClaimsSet
import org.springframework.security.oauth2.jwt.JwtEncoder
import org.springframework.security.oauth2.jwt.JwtEncoderParameters
import org.springframework.security.oauth2.jwt.NimbusJwtEncoder
import org.springframework.test.context.DynamicPropertyRegistry
import org.voidchat.common.grpc.INTERNAL_AUDIENCE
import org.voidchat.common.grpc.INTERNAL_SCOPE
import java.net.InetAddress
import java.net.InetSocketAddress
import java.time.Clock
import java.time.Duration
import java.time.Instant

/** The claims of one token [TestIssuer] signs. Plain data: a test derives the variant it needs with `copy()`. */
data class TokenClaims(
    val subject: String,
    val scopes: List<String>,
    val issuer: String,
    val audience: List<String>,
    val issuedAt: Instant,
    val expiresAt: Instant,
    val extra: Map<String, Any> = emptyMap(),
)

/**
 * A token issuer for tests, so they run the production configuration: it signs real RS256 tokens with
 * [NimbusJwtEncoder] and serves its key set over HTTP, as identity does, and [properties] point a service's
 * `spring.security.oauth2.resourceserver.jwt.*` at it.
 *
 * ```
 * @DynamicPropertySource
 * @JvmStatic
 * fun issuer(registry: DynamicPropertyRegistry) = TestIssuer.shared.register(registry)
 *
 * client.get().uri("/api/v1/me").headers { it.setBearerAuth(TestIssuer.shared.token(userId = 42)) }
 * ```
 *
 * Besides valid tokens it makes the ones a service must refuse: expired more than a minute ago (past the
 * framework's clock skew), signed by another key under the same key id, from another issuer, for another audience,
 * and with a subject that is not a user id.
 */
class TestIssuer private constructor(
    private val server: HttpServer,
    private val encoder: JwtEncoder,
    private val strangerEncoder: JwtEncoder,
    private val clock: Clock,
) : AutoCloseable {
    /** The issuer name tokens carry, which is also where the key set is served. */
    val issuer: String = "http://${server.address.hostString}:${server.address.port}"

    /** The address of the key set. */
    val jwkSetUri: String = "$issuer$JWK_SET_PATH"

    /** The resource-server properties of a service that trusts this issuer, as a service sets them for identity. */
    fun properties(): Map<String, String> =
        mapOf(
            "spring.security.oauth2.resourceserver.jwt.jwk-set-uri" to jwkSetUri,
            "spring.security.oauth2.resourceserver.jwt.issuer-uri" to issuer,
            "spring.security.oauth2.resourceserver.jwt.audiences" to AUDIENCE,
        )

    /** Adds [properties] to a Spring test's `@DynamicPropertySource`. */
    fun register(registry: DynamicPropertyRegistry) = properties().forEach { (name, value) -> registry.add(name) { value } }

    /** The claims of a valid token for [userId] with [scopes], issued now for 15 minutes, plus [extra] claims. */
    fun claims(
        userId: Long,
        scopes: List<String> = listOf(API_SCOPE),
        extra: Map<String, Any> = emptyMap(),
    ): TokenClaims {
        val now = clock.instant()
        return TokenClaims(
            subject = userId.toString(),
            scopes = scopes,
            issuer = issuer,
            audience = listOf(AUDIENCE),
            issuedAt = now,
            expiresAt = now + LIFETIME,
            extra = extra,
        )
    }

    /** [claims] signed with this issuer's key. */
    fun sign(claims: TokenClaims): String = encoder.encode(claims)

    /** [claims] signed with another key that has the same key id: the signature does not verify. */
    fun signWithAnotherKey(claims: TokenClaims): String = strangerEncoder.encode(claims)

    /** A valid token for [userId] with [scopes] and [extra] claims. */
    fun token(
        userId: Long,
        scopes: List<String> = listOf(API_SCOPE),
        extra: Map<String, Any> = emptyMap(),
    ): String = sign(claims(userId, scopes, extra))

    /** A token that expired two minutes ago, beyond the minute of clock skew the framework allows. */
    fun expiredToken(userId: Long): String {
        val claims = claims(userId)
        val expiresAt = claims.issuedAt - EXPIRED_FOR
        return sign(claims.copy(issuedAt = expiresAt - LIFETIME, expiresAt = expiresAt))
    }

    /** A token signed by a key this issuer does not publish. */
    fun tokenSignedByAnotherKey(userId: Long): String = signWithAnotherKey(claims(userId))

    /** A token naming another issuer. */
    fun tokenFromAnotherIssuer(userId: Long): String = sign(claims(userId).copy(issuer = "https://elsewhere.example"))

    /** A token for another audience, such as a service token. */
    fun tokenForAnotherAudience(userId: Long): String = sign(claims(userId).copy(audience = listOf("voidchat-internal")))

    /** A token whose subject is [subject], such as one that is not a user id. */
    fun tokenWithSubject(subject: String): String = sign(claims(1).copy(subject = subject))

    /**
     * A service token, as identity issues one to a service with the client credentials grant: its subject is the
     * service's [clientId], its audience [INTERNAL_AUDIENCE] and its scopes [scopes].
     */
    fun serviceToken(
        clientId: String = "svc-test",
        scopes: List<String> = listOf(INTERNAL_SCOPE),
    ): String = sign(claims(1, scopes).copy(subject = clientId, audience = listOf(INTERNAL_AUDIENCE)))

    /** Stops serving the key set. */
    override fun close() = server.stop(0)

    companion object {
        /** The audience of tokens for the REST API. */
        const val AUDIENCE = "voidchat-api"

        /** The scope of the REST API. */
        const val API_SCOPE = "api"

        /** The path of the key set, as identity serves it. */
        const val JWK_SET_PATH = "/oauth2/jwks"

        private const val KEY_ID = "test-signing-key"
        private const val RSA_BITS = 2048
        private val LIFETIME: Duration = Duration.ofMinutes(15)
        private val EXPIRED_FOR: Duration = Duration.ofMinutes(2)

        /** One issuer for every test in the JVM, so test classes share their Spring contexts. */
        val shared: TestIssuer by lazy { start() }

        /**
         * Generates a key and starts serving its key set on loopback [port], by default a free one. A fixed port is for
         * running services by hand, whose settings name the issuer's address (server/e2e's devIssuer task).
         */
        fun start(
            clock: Clock = Clock.systemUTC(),
            port: Int = 0,
        ): TestIssuer {
            val key = rsaKey()
            val jwkSet = JWKSet(key.toPublicJWK()).toString().encodeToByteArray()
            val server = HttpServer.create(InetSocketAddress(InetAddress.getLoopbackAddress(), port), 0)
            server.createContext(JWK_SET_PATH) { exchange -> exchange.respondJson(jwkSet) }
            server.start()
            return TestIssuer(server, encoderFor(key), encoderFor(rsaKey()), clock)
        }

        private fun rsaKey(): RSAKey =
            RSAKeyGenerator(RSA_BITS)
                .keyID(KEY_ID)
                .keyUse(KeyUse.SIGNATURE)
                .algorithm(JWSAlgorithm.RS256)
                .generate()

        private fun encoderFor(key: RSAKey): JwtEncoder = NimbusJwtEncoder(ImmutableJWKSet(JWKSet(key)))

        private fun HttpExchange.respondJson(body: ByteArray) =
            use {
                responseHeaders.add("Content-Type", "application/json")
                sendResponseHeaders(HTTP_OK, body.size.toLong())
                responseBody.use { it.write(body) }
            }

        private const val HTTP_OK = 200

        private fun JwtEncoder.encode(claims: TokenClaims): String =
            encode(JwtEncoderParameters.from(JwsHeader.with(SignatureAlgorithm.RS256).keyId(KEY_ID).build(), claims.toClaimsSet()))
                .tokenValue

        private fun TokenClaims.toClaimsSet(): JwtClaimsSet =
            JwtClaimsSet
                .builder()
                .issuer(issuer)
                .subject(subject)
                .audience(audience)
                .issuedAt(issuedAt)
                .expiresAt(expiresAt)
                .claims { claims ->
                    if (scopes.isNotEmpty()) claims["scope"] = scopes
                    claims.putAll(extra)
                }.build()
    }
}
