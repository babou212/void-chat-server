package org.voidchat.common.grpc

import io.grpc.Status
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.grpc.client.GrpcChannelFactory
import org.voidchat.common.grpc.GrpcTestApplication.Companion.PROBE_ADMIN_SCOPE
import org.voidchat.common.testing.TestIssuer
import org.voidchat.proto.testing.v1.echoRequest
import org.voidchat.proto.testing.v1.elevatedRequest
import kotlin.test.assertEquals

class GrpcServerSecurityTest
    @Autowired
    constructor(
        private val channels: GrpcChannelFactory,
    ) : GrpcChassisTest() {
        private val issuer = TestIssuer.shared

        @Test
        fun `a valid service token is accepted`() =
            runBlocking<Unit> {
                val response = probeStub(channels, issuer.serviceToken()).echo(echoRequest { text = "hello" })

                assertEquals("hello", response.text)
            }

        @Test
        fun `no token is UNAUTHENTICATED`() =
            runBlocking<Unit> {
                expectStatus(Status.Code.UNAUTHENTICATED) { probeStub(channels, token = null).echo(echoRequest { text = "hello" }) }
            }

        @Test
        fun `a person's access token is UNAUTHENTICATED`() =
            runBlocking<Unit> {
                expectStatus(
                    Status.Code.UNAUTHENTICATED,
                ) { probeStub(channels, issuer.token(userId = 42)).echo(echoRequest { text = "hello" }) }
            }

        @Test
        fun `a token for another audience is UNAUTHENTICATED`() =
            runBlocking<Unit> {
                val elsewhere =
                    issuer.sign(
                        issuer
                            .claims(
                                userId = 1,
                                scopes = listOf(INTERNAL_SCOPE),
                            ).copy(subject = "svc-test", audience = listOf("voidchat-elsewhere")),
                    )

                expectStatus(Status.Code.UNAUTHENTICATED) { probeStub(channels, elsewhere).echo(echoRequest { text = "hello" }) }
            }

        @Test
        fun `a service token signed by another key is UNAUTHENTICATED`() =
            runBlocking<Unit> {
                val forged =
                    issuer.signWithAnotherKey(
                        issuer
                            .claims(
                                userId = 1,
                                scopes = listOf(INTERNAL_SCOPE),
                            ).copy(subject = "svc-test", audience = listOf(INTERNAL_AUDIENCE)),
                    )

                expectStatus(Status.Code.UNAUTHENTICATED) { probeStub(channels, forged).echo(echoRequest { text = "hello" }) }
            }

        @Test
        fun `a service token without the scope internal is PERMISSION_DENIED`() =
            runBlocking<Unit> {
                expectStatus(Status.Code.PERMISSION_DENIED) {
                    probeStub(channels, issuer.serviceToken(scopes = listOf("other"))).echo(echoRequest { text = "hello" })
                }
            }

        @Test
        fun `a service token without the method's extra scope is PERMISSION_DENIED`() =
            runBlocking<Unit> {
                expectStatus(Status.Code.PERMISSION_DENIED) {
                    probeStub(channels, issuer.serviceToken(scopes = listOf(INTERNAL_SCOPE))).elevated(elevatedRequest { text = "hello" })
                }
                // A per-method rule still demands internal: the extra scope alone is not enough.
                expectStatus(Status.Code.PERMISSION_DENIED) {
                    probeStub(
                        channels,
                        issuer.serviceToken(scopes = listOf(PROBE_ADMIN_SCOPE)),
                    ).elevated(elevatedRequest { text = "hello" })
                }
            }

        @Test
        fun `a service token with the method's extra scope is accepted and the handler sees who called`() =
            runBlocking<Unit> {
                val token = issuer.serviceToken(clientId = "svc-admin", scopes = listOf(INTERNAL_SCOPE, PROBE_ADMIN_SCOPE))

                val response = probeStub(channels, token).elevated(elevatedRequest { text = "hello" })

                assertEquals("hello as svc-admin", response.text)
            }
    }
