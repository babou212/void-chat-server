package org.voidchat.gateway

import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.web.server.LocalServerPort
import org.voidchat.common.testing.TestIssuer
import org.voidchat.gateway.testing.TestGatewayClient
import org.voidchat.protocol.gateway.CloseCode
import org.voidchat.protocol.gateway.GatewayCodec
import org.voidchat.protocol.gateway.Op
import kotlin.test.assertEquals

/** AC7, codes 4001 to 4005: each protocol error closes the socket with its code. 4008 and 4009 have classes of their own. */
class ProtocolErrorsTest
    @Autowired
    constructor(
        @param:LocalServerPort private val port: Int,
    ) : GatewayIntegrationTest() {
        @Test
        fun `an unknown op closes with 4001`() = expectClose(CloseCode.UNKNOWN_OPCODE) { sendText("""{"op":99,"d":null}""") }

        @Test
        fun `an op only the server sends closes with 4001`() =
            expectClose(CloseCode.UNKNOWN_OPCODE) { sendText("""{"op":${Op.DISPATCH.code},"d":{},"s":1,"t":"READY"}""") }

        @Test
        fun `a frame that is not JSON closes with 4002`() = expectClose(CloseCode.DECODE_ERROR) { sendText("hello") }

        @Test
        fun `a payload that does not fit its op closes with 4002`() =
            expectClose(CloseCode.DECODE_ERROR) { sendText("""{"op":2,"d":{}}""") }

        @Test
        fun `a binary frame closes with 4002`() = expectClose(CloseCode.DECODE_ERROR) { sendBinary(byteArrayOf(1, 2, 3)) }

        @Test
        fun `a frame over the size limit closes with 4002`() =
            expectClose(CloseCode.DECODE_ERROR) {
                sendText(TestGatewayClient.identifyFrame("x".repeat(GatewayCodec.MAX_CLIENT_FRAME_BYTES)))
            }

        @Test
        fun `a heartbeat before IDENTIFY closes with 4003`() = expectClose(CloseCode.NOT_AUTHENTICATED) { heartbeat(null) }

        @Test
        fun `IDENTIFY with a token that does not verify closes with 4004`() =
            expectClose(CloseCode.AUTHENTICATION_FAILED) { sendText(TestGatewayClient.identifyFrame("not-a-token")) }

        @Test
        fun `IDENTIFY with an expired token closes with 4004`() =
            expectClose(
                CloseCode.AUTHENTICATION_FAILED,
            ) { sendText(TestGatewayClient.identifyFrame(TestIssuer.shared.expiredToken(newUserId()))) }

        @Test
        fun `RESUME with a token signed by another key closes with 4004`() =
            expectClose(CloseCode.AUTHENTICATION_FAILED) {
                resume(TestIssuer.shared.tokenSignedByAnotherKey(newUserId()), sessionId = "0".repeat(32), seq = 1)
            }

        @Test
        fun `a second IDENTIFY closes with 4005`() =
            expectClose(CloseCode.ALREADY_AUTHENTICATED) {
                val token = tokenFor(newUserId())
                identify(token)
                sendText(TestGatewayClient.identifyFrame(token))
            }

        @Test
        fun `RESUME on a socket that has a session closes with 4005`() =
            expectClose(CloseCode.ALREADY_AUTHENTICATED) {
                val token = tokenFor(newUserId())
                val ready = identify(token)
                resume(token, ready.sessionId, seq = 1)
            }

        private fun expectClose(
            code: CloseCode,
            act: suspend TestGatewayClient.() -> Unit,
        ) = runBlocking<Unit> {
            connectClient(port).use { client ->
                assertEquals(Op.HELLO.code, client.nextFrame().op)
                client.act()
                assertEquals(code.code, client.awaitClose())
            }
        }
    }
