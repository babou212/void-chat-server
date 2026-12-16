package org.voidchat.gateway

import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.web.server.LocalServerPort
import org.voidchat.common.testing.TestIssuer
import org.voidchat.gateway.testing.HandshakeRefused
import org.voidchat.gateway.testing.TestGatewayClient
import org.voidchat.protocol.gateway.CloseCode
import org.voidchat.protocol.gateway.Op
import kotlin.test.assertEquals

/** AC8: the token must be for the REST API with the scope api, and browsers are turned away at the handshake. */
class TokenAndOriginTest
    @Autowired
    constructor(
        @param:LocalServerPort private val port: Int,
    ) : GatewayIntegrationTest() {
        @Test
        fun `IDENTIFY with a token for another audience closes with 4004`() =
            expectAuthenticationFailed { identifyWith(TestIssuer.shared.tokenForAnotherAudience(newUserId())) }

        @Test
        fun `IDENTIFY with a token without the scope api closes with 4004`() =
            expectAuthenticationFailed { identifyWith(TestIssuer.shared.token(newUserId(), scopes = listOf("elevated"))) }

        @Test
        fun `RESUME with a token without the scope api closes with 4004`() =
            expectAuthenticationFailed {
                resume(TestIssuer.shared.token(newUserId(), scopes = listOf("elevated")), sessionId = "0".repeat(32), seq = 1)
            }

        @Test
        fun `a handshake with an Origin header is refused with 403`() =
            runBlocking<Unit> {
                val refused = TestGatewayClient.connect(gatewayUrl(port), headers = mapOf("Origin" to "https://example.com"))
                assertEquals(HandshakeRefused(403), refused.leftOrNull())
            }

        private suspend fun TestGatewayClient.identifyWith(token: String) = sendText(TestGatewayClient.identifyFrame(token))

        private fun expectAuthenticationFailed(act: suspend TestGatewayClient.() -> Unit) =
            runBlocking<Unit> {
                connectClient(port).use { client ->
                    assertEquals(Op.HELLO.code, client.nextFrame().op)
                    client.act()
                    assertEquals(CloseCode.AUTHENTICATION_FAILED.code, client.awaitClose())
                }
            }
    }
