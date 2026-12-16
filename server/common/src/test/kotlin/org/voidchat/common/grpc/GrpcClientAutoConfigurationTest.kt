package org.voidchat.common.grpc

import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.http.HttpHeaders
import org.springframework.test.web.reactive.server.WebTestClient

/** A service that calls other services over gRPC is an OAuth2 client of identity; its REST side must not change. */
class GrpcClientAutoConfigurationTest
    @Autowired
    constructor(
        private val client: WebTestClient,
    ) : GrpcChassisTest() {
        @Test
        fun `a service with a client registration keeps the REST chassis' bearer-token chain`() {
            // Boot's OAuth2 client auto-configuration would otherwise install a login chain that redirects.
            client
                .get()
                .uri("/api/v1/anything")
                .exchange()
                .expectStatus()
                .isUnauthorized
                .expectHeader()
                .valueEquals(HttpHeaders.WWW_AUTHENTICATE, "Bearer")
        }
    }
