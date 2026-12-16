package org.voidchat.edge.ratelimit

import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.webtestclient.autoconfigure.AutoConfigureWebTestClient
import org.springframework.http.HttpHeaders
import org.springframework.http.HttpStatus
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.springframework.test.web.reactive.server.WebTestClient
import org.voidchat.common.testing.TestIssuer
import org.voidchat.common.web.CommonErrorCodes
import org.voidchat.edge.EdgeErrorCodes
import org.voidchat.edge.RouteSpec
import org.voidchat.edge.StubUpstream
import org.voidchat.edge.TRUSTING_LOOPBACK
import org.voidchat.edge.expectProblem
import org.voidchat.edge.isolatedRedisUrl
import org.voidchat.edge.marker
import org.voidchat.edge.newAddress
import org.voidchat.edge.newUserId
import org.voidchat.edge.registerEdge
import org.voidchat.edge.tokenFor
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/** Refused tokens count against their address, so guessing tokens or key ids is slow. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@AutoConfigureWebTestClient
class InvalidTokenLimitTest
    @Autowired
    constructor(
        private val client: WebTestClient,
    ) {
        private fun call(
            path: String,
            from: String,
            token: String?,
        ): WebTestClient.ResponseSpec =
            client
                .get()
                .uri(path)
                .header("X-Forwarded-For", from)
                .headers { headers -> token?.let(headers::setBearerAuth) }
                .exchange()

        @Test
        fun `30 bad tokens are 401, the 31st is 429, and then the address waits whatever token it sends`() {
            val address = newAddress()
            val query = marker()
            val bad = TestIssuer.shared.tokenSignedByAnotherKey(newUserId())

            repeat(
                30,
            ) { call("/api/v1/canary/pings?$query", address, bad).expectProblem(HttpStatus.UNAUTHORIZED, CommonErrorCodes.INVALID_TOKEN) }
            call("/api/v1/canary/pings?$query", address, bad)
                .expectHeader()
                .valueEquals(BUCKET_HEADER, INVALID_TOKEN_BUCKET)
                .expectHeader()
                .exists(HttpHeaders.RETRY_AFTER)
                .expectProblem(HttpStatus.TOO_MANY_REQUESTS, EdgeErrorCodes.RATE_LIMITED)
            // The token is not read until the bucket refills, so a valid one waits too.
            call(
                "/api/v1/canary/pings?$query",
                address,
                tokenFor(),
            ).expectProblem(HttpStatus.TOO_MANY_REQUESTS, EdgeErrorCodes.RATE_LIMITED)

            assertTrue(canary.requestsMarked(query).isEmpty())
            // Another address is not affected.
            call("/api/v1/canary/pings?$query", newAddress(), bad).expectProblem(HttpStatus.UNAUTHORIZED, CommonErrorCodes.INVALID_TOKEN)
        }

        @Test
        fun `malformed tokens count as bad signatures do`() {
            val address = newAddress()
            val bad = TestIssuer.shared.tokenSignedByAnotherKey(newUserId())

            (1..30).forEach { attempt ->
                call("/api/v1/canary/pings", address, if (attempt % 2 == 0) "not-a-token" else bad)
                    .expectProblem(HttpStatus.UNAUTHORIZED, CommonErrorCodes.INVALID_TOKEN)
            }

            call("/api/v1/canary/pings", address, bad).expectProblem(HttpStatus.TOO_MANY_REQUESTS, EdgeErrorCodes.RATE_LIMITED)
        }

        @Test
        fun `tokens with a good signature but stale or foreign claims are refused but do not count, so valid ones pass`() {
            val address = newAddress()
            val query = marker()
            val issuer = TestIssuer.shared
            val stale =
                listOf(
                    issuer.expiredToken(newUserId()),
                    issuer.tokenFromAnotherIssuer(newUserId()),
                    issuer.tokenForAnotherAudience(newUserId()),
                )

            (1..31).forEach { attempt ->
                call("/api/v1/canary/pings?$query", address, stale[attempt % stale.size])
                    .expectProblem(HttpStatus.UNAUTHORIZED, CommonErrorCodes.INVALID_TOKEN)
            }

            call("/api/v1/canary/pings?$query", address, tokenFor()).expectStatus().isOk
            assertEquals(1, canary.requestsMarked(query).size)
        }

        @Test
        fun `missing tokens, and bad tokens on open routes, do not count`() {
            val address = newAddress()
            val bad = TestIssuer.shared.tokenSignedByAnotherKey(newUserId())

            repeat(
                31,
            ) {
                call(
                    "/api/v1/canary/pings",
                    address,
                    token = null,
                ).expectProblem(HttpStatus.UNAUTHORIZED, CommonErrorCodes.UNAUTHENTICATED)
            }
            repeat(31) { call("/api/v1/gateway", address, bad).expectStatus().isOk }

            call("/api/v1/canary/pings", address, bad).expectProblem(HttpStatus.UNAUTHORIZED, CommonErrorCodes.INVALID_TOKEN)
        }

        companion object {
            private val canary = StubUpstream.start()

            /** The Redis database of this class's edge. */

            private val redisUrl = isolatedRedisUrl()

            @JvmStatic
            @DynamicPropertySource
            fun edge(registry: DynamicPropertyRegistry) =
                registerEdge(
                    registry,
                    redisUrl = redisUrl,
                    routes = listOf(RouteSpec(id = "canary", paths = listOf("/api/v1/canary/**"), uri = canary.uri)),
                    settings = TRUSTING_LOOPBACK,
                )
        }
    }
