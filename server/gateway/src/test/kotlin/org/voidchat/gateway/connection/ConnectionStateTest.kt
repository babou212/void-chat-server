package org.voidchat.gateway.connection

import arrow.core.left
import arrow.core.right
import org.junit.jupiter.api.Test
import org.voidchat.gateway.node.IdentifyRefused
import org.voidchat.gateway.node.InvalidSession
import org.voidchat.gateway.session.ReplayGap
import org.voidchat.gateway.session.SessionId
import org.voidchat.protocol.gateway.ClientFrame
import org.voidchat.protocol.gateway.CloseCode
import org.voidchat.protocol.gateway.GatewayCodec
import kotlin.test.assertEquals
import kotlin.test.assertFalse

class ConnectionStateTest {
    private val awaiting = ConnectionState.AwaitingIdentify
    private val identified = ConnectionState.Identified(SessionId("a".repeat(32)))
    private val identify = ClientFrame.Identify("token")
    private val resume = ClientFrame.Resume("token", "b".repeat(32), 4)
    private val heartbeat = ClientFrame.Heartbeat(3)

    @Test
    fun `IDENTIFY and RESUME open a connection`() {
        assertEquals(ConnectionStep.Identify("token").right(), onFrame(awaiting, identify))
        assertEquals(ConnectionStep.Resume("token", SessionId("b".repeat(32)), 4).right(), onFrame(awaiting, resume))
    }

    @Test
    fun `anything else first closes with 4003, a heartbeat included`() {
        assertEquals(CloseCode.NOT_AUTHENTICATED.left(), onFrame(awaiting, heartbeat))
        assertEquals(CloseCode.NOT_AUTHENTICATED.left(), onFrame(awaiting, ClientFrame.Heartbeat(null)))
    }

    @Test
    fun `a connection with a session heartbeats, and IDENTIFY or RESUME again closes with 4005`() {
        assertEquals(ConnectionStep.Heartbeat.right(), onFrame(identified, heartbeat))
        assertEquals(CloseCode.ALREADY_AUTHENTICATED.left(), onFrame(identified, identify))
        assertEquals(CloseCode.ALREADY_AUTHENTICATED.left(), onFrame(identified, resume))
    }

    @Test
    fun `frames that cannot be decoded close with the code of their error`() {
        assertEquals(CloseCode.UNKNOWN_OPCODE.left(), onInbound(awaiting, Inbound.Text("""{"op":99,"d":null}""")))
        assertEquals(
            CloseCode.UNKNOWN_OPCODE.left(),
            onInbound(identified, Inbound.Text("""{"op":11,"d":null}""")),
            "HEARTBEAT_ACK is the server's",
        )
        assertEquals(CloseCode.DECODE_ERROR.left(), onInbound(awaiting, Inbound.Text("not json")))
        assertEquals(CloseCode.DECODE_ERROR.left(), onInbound(awaiting, Inbound.Text("""{"op":2,"d":{}}""")))
        assertEquals(CloseCode.DECODE_ERROR.left(), onInbound(identified, Inbound.Binary))
    }

    @Test
    fun `a frame over the size limit closes with 4002`() {
        val oversized = """{"op":2,"d":{"token":"${"x".repeat(GatewayCodec.MAX_CLIENT_FRAME_BYTES)}"}}"""

        assertEquals(CloseCode.DECODE_ERROR.left(), onInbound(awaiting, Inbound.Text(oversized)))
    }

    @Test
    fun `decoded frames follow the rules of onFrame, and pings are left to the transport`() {
        assertEquals(ConnectionStep.Identify("t").right(), onInbound(awaiting, Inbound.Text("""{"op":2,"d":{"token":"t"}}""")))
        assertEquals(CloseCode.NOT_AUTHENTICATED.left(), onInbound(awaiting, Inbound.Text("""{"op":1,"d":null}""")))
        assertEquals(ConnectionStep.Ignore.right(), onInbound(awaiting, Inbound.Control))
    }

    @Test
    fun `a closing connection ignores whatever still arrives`() {
        listOf(Inbound.Text("not json"), Inbound.Binary, Inbound.Text("""{"op":2,"d":{"token":"t"}}""")).forEach { inbound ->
            assertEquals(ConnectionStep.Ignore.right(), onInbound(ConnectionState.Closing, inbound))
        }
    }

    @Test
    fun `steps never show the token`() {
        assertFalse("secret" in ConnectionStep.Identify("secret").toString())
        assertFalse("secret" in ConnectionStep.Resume("secret", SessionId("c".repeat(32)), 1).toString())
    }

    @Test
    fun `IDENTIFY with a token that is not accepted closes with 4004`() {
        listOf(AuthenticationFailure.Rejected("BadJwtException"), AuthenticationFailure.MissingScope).forEach { failure ->
            assertEquals(Reply.Close(CloseCode.AUTHENTICATION_FAILED), afterIdentify(failure.left()))
        }
    }

    @Test
    fun `IDENTIFY the node refused closes with 4000, and one it took identifies the connection`() {
        val sessionId = SessionId("d".repeat(32))

        listOf(
            IdentifyRefused.NoSlot,
            IdentifyRefused.ConnectionGone,
            IdentifyRefused.Unrouted,
            IdentifyRefused.FellBehind,
        ).forEach { refused ->
            assertEquals(CloseCode.UNKNOWN_ERROR, refused.closeCode())
            assertEquals(Reply.Close(CloseCode.UNKNOWN_ERROR), afterIdentify(refused.left().right()))
        }
        assertEquals(Reply.Continue(ConnectionState.Identified(sessionId)), afterIdentify(sessionId.right().right()))
    }

    @Test
    fun `RESUME with a token that is not accepted closes with 4004`() {
        assertEquals(Reply.Close(CloseCode.AUTHENTICATION_FAILED), afterResume(AuthenticationFailure.MissingScope.left()))
    }

    @Test
    fun `RESUME that cannot be honoured sends INVALID_SESSION, not resumable, and awaits IDENTIFY again`() {
        val invalid = Reply.Continue(ConnectionState.AwaitingIdentify, GatewayCodec.invalidSession(resumable = false))

        listOf(InvalidSession.Unknown, InvalidSession.OtherUser, InvalidSession.Expired, InvalidSession.Gap(ReplayGap.Ahead(7, 6)))
            .forEach { refused -> assertEquals(invalid, afterResume(refused.left().right())) }
    }

    @Test
    fun `RESUME that worked identifies the connection, with nothing more to send`() {
        val sessionId = SessionId("e".repeat(32))

        assertEquals(Reply.Continue(ConnectionState.Identified(sessionId)), afterResume(sessionId.right().right()))
    }
}
