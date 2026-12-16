package org.voidchat.protocol.gateway

import arrow.core.left
import arrow.core.right
import kotlinx.serialization.json.int
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.long
import org.voidchat.protocol.ProtocolJson
import org.voidchat.protocol.Snowflake
import org.voidchat.protocol.canary.CanaryPingDto
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.time.Instant

class GatewayCodecTest {
    @Test
    fun `the decode table`() {
        val table =
            listOf(
                """{"op":2,"d":{"token":"t0k3n"}}""" to ClientFrame.Identify("t0k3n").right(),
                """{"op":1,"d":41}""" to ClientFrame.Heartbeat(41).right(),
                """{"op":1,"d":null}""" to ClientFrame.Heartbeat(null).right(),
                """{"op":6,"d":{"token":"t0k3n","session_id":"s1","seq":17}}""" to ClientFrame.Resume("t0k3n", "s1", 17).right(),
                """not json""" to DecodeError.NotJson.left(),
                """{"op":3,"d":{}}""" to DecodeError.UnknownOp(3).left(),
                """{"op":2,"d":{}}""" to DecodeError.BadPayload(Op.IDENTIFY, "token must be a non-blank string").left(),
                """{"op":10,"d":{"heartbeat_interval":41250}}""" to DecodeError.ServerOnlyOp(Op.HELLO).left(),
                """{"op":0,"d":{},"s":1,"t":"READY"}""" to DecodeError.ServerOnlyOp(Op.DISPATCH).left(),
            )

        table.forEach { (text, expected) -> assertEquals(expected, GatewayCodec.decode(text), text) }
    }

    @Test
    fun `a heartbeat without d carries no sequence`() {
        assertEquals(ClientFrame.Heartbeat(null).right(), GatewayCodec.decode("""{"op":1}"""))
    }

    @Test
    fun `frame fields a client does not need and unknown ones are ignored`() {
        assertEquals(
            ClientFrame.Identify("t0k3n").right(),
            GatewayCodec.decode("""{"op":2,"d":{"token":"t0k3n","later":true},"s":null,"t":null,"x":1}"""),
        )
    }

    @Test
    fun `every op only the server sends is rejected`() {
        val serverOps = listOf(Op.DISPATCH, Op.RECONNECT, Op.INVALID_SESSION, Op.HELLO, Op.HEARTBEAT_ACK)

        serverOps.forEach { op ->
            assertEquals(DecodeError.ServerOnlyOp(op).left(), GatewayCodec.decode("""{"op":${op.code},"d":null}"""))
        }
    }

    @Test
    fun `a frame over 4096 UTF-8 bytes is too large`() {
        val padding = "x".repeat(GatewayCodec.MAX_CLIENT_FRAME_BYTES)
        // 2 + 1366 * 3 = 4100 bytes in UTF-8, but only 1368 UTF-16 units.
        val threeByteChars = "\"" + "€".repeat(1366) + "\""

        assertEquals(DecodeError.TooLarge.left(), GatewayCodec.decode("""{"op":1,"d":null,"pad":"$padding"}"""))
        assertEquals(DecodeError.TooLarge.left(), GatewayCodec.decode(threeByteChars))
    }

    @Test
    fun `a frame of exactly 4096 UTF-8 bytes is read`() {
        val prefix = """{"op":1,"d":null,"pad":""""
        val frame = prefix + "x".repeat(GatewayCodec.MAX_CLIENT_FRAME_BYTES - prefix.length - 2) + "\"}"

        assertEquals(GatewayCodec.MAX_CLIENT_FRAME_BYTES, frame.encodeToByteArray().size)
        assertEquals(ClientFrame.Heartbeat(null).right(), GatewayCodec.decode(frame))
    }

    @Test
    fun `JSON that is not a frame is a bad frame`() {
        assertEquals(DecodeError.BadFrame("a frame is a JSON object").left(), GatewayCodec.decode("""[1,2]"""))
        assertEquals(DecodeError.BadFrame("op must be an integer").left(), GatewayCodec.decode("""{"d":null}"""))
        assertEquals(DecodeError.BadFrame("op must be an integer").left(), GatewayCodec.decode("""{"op":"2","d":{"token":"t"}}"""))
        assertEquals(DecodeError.BadFrame("op must be an integer").left(), GatewayCodec.decode("""{"op":2.5}"""))
    }

    @Test
    fun `payloads that do not fit their op are bad payloads`() {
        val token = "token must be a non-blank string"
        val sessionId = "session_id must be a non-blank string"
        val seq = "seq must be a non-negative integer"
        val heartbeat = "d must be a non-negative integer"
        val table =
            listOf(
                """{"op":2}""" to DecodeError.BadPayload(Op.IDENTIFY, "d must be an object"),
                """{"op":2,"d":{"token":42}}""" to DecodeError.BadPayload(Op.IDENTIFY, token),
                """{"op":2,"d":{"token":" "}}""" to DecodeError.BadPayload(Op.IDENTIFY, token),
                """{"op":1,"d":"41"}""" to DecodeError.BadPayload(Op.HEARTBEAT, heartbeat),
                """{"op":1,"d":-1}""" to DecodeError.BadPayload(Op.HEARTBEAT, heartbeat),
                """{"op":1,"d":true}""" to DecodeError.BadPayload(Op.HEARTBEAT, heartbeat),
                """{"op":6,"d":{"token":"t","seq":1}}""" to DecodeError.BadPayload(Op.RESUME, sessionId),
                """{"op":6,"d":{"token":"t","session_id":"s"}}""" to DecodeError.BadPayload(Op.RESUME, seq),
                """{"op":6,"d":{"token":"t","session_id":"s","seq":-1}}""" to DecodeError.BadPayload(Op.RESUME, seq),
                """{"op":6,"d":{"session_id":"s","seq":1}}""" to DecodeError.BadPayload(Op.RESUME, token),
            )

        table.forEach { (text, expected) -> assertEquals(expected.left(), GatewayCodec.decode(text), text) }
    }

    @Test
    fun `neither a decode error nor a decoded frame repeats the token`() {
        val error = GatewayCodec.decode("""{"op":6,"d":{"token":"secret-token","session_id":7,"seq":1}}""")

        assertEquals(DecodeError.BadPayload(Op.RESUME, "session_id must be a non-blank string").left(), error)
        assertEquals(false, "secret-token" in error.toString())
        assertEquals(false, "secret-token" in ClientFrame.Identify("secret-token").toString())
        assertEquals(false, "secret-token" in ClientFrame.Resume("secret-token", "s", 1).toString())
    }

    @Test
    fun `an unknown or server-only op closes with 4001 and every other decode error with 4002`() {
        val expected =
            mapOf(
                DecodeError.UnknownOp(3) to 4001,
                DecodeError.ServerOnlyOp(Op.HELLO) to 4001,
                DecodeError.NotJson to 4002,
                DecodeError.TooLarge to 4002,
                DecodeError.BadFrame("op must be an integer") to 4002,
                DecodeError.BadPayload(Op.IDENTIFY, "d must be an object") to 4002,
            )

        expected.forEach { (error, code) -> assertEquals(code, closeCodeOf(error).code, error.toString()) }
    }

    @Test
    fun `close codes keep their numbers`() {
        assertEquals(
            mapOf(
                CloseCode.UNKNOWN_ERROR to 4000,
                CloseCode.UNKNOWN_OPCODE to 4001,
                CloseCode.DECODE_ERROR to 4002,
                CloseCode.NOT_AUTHENTICATED to 4003,
                CloseCode.AUTHENTICATION_FAILED to 4004,
                CloseCode.ALREADY_AUTHENTICATED to 4005,
                CloseCode.RATE_LIMITED to 4008,
                CloseCode.SESSION_TIMED_OUT to 4009,
            ),
            CloseCode.entries.associateWith { it.code },
        )
    }

    @Test
    fun `op codes keep their numbers`() {
        assertEquals(
            mapOf(
                Op.DISPATCH to 0,
                Op.HEARTBEAT to 1,
                Op.IDENTIFY to 2,
                Op.RESUME to 6,
                Op.RECONNECT to 7,
                Op.INVALID_SESSION to 9,
                Op.HELLO to 10,
                Op.HEARTBEAT_ACK to 11,
            ),
            Op.entries.associateWith { it.code },
        )
    }

    @Test
    fun `dispatch splices the ready-made JSON in byte for byte`() {
        assertEquals(
            """{"op":0,"d":{"id":1},"s":3,"t":"CANARY_PING"}""",
            GatewayCodec.dispatch(3, "CANARY_PING", """{"id":1}"""),
        )
    }

    @Test
    fun `dispatch does not reformat the JSON it splices in`() {
        val json = """{ "b" : 1 ,"a":[ 2,3 ] }"""

        assertEquals("""{"op":0,"d":$json,"s":12,"t":"X"}""", GatewayCodec.dispatch(12, "X", json))
    }

    @Test
    fun `dispatch escapes the event type`() {
        val frame = ProtocolJson.parseToJsonElement(GatewayCodec.dispatch(1, "A\"B\\C", "null")).jsonObject

        assertEquals("A\"B\\C", frame.getValue("t").jsonPrimitive.content)
    }

    @Test
    fun `quotes and a backslash and a newline and emoji and a closing script tag survive DTO to JSON to dispatch to parse`() {
        val ping =
            CanaryPingDto(
                id = Snowflake.compose(1000, 5, 7),
                userId = Snowflake(42),
                text = "she said \"gg\" \\ then\nleft 🎮👾 </script><script>alert(1)</script>",
                createdAt = Instant.parse("2026-01-01T00:00:01Z"),
            )

        val frame = GatewayCodec.dispatch(5, "CANARY_PING", ProtocolJson.encodeToString(CanaryPingDto.serializer(), ping))
        val parsed = ProtocolJson.parseToJsonElement(frame).jsonObject

        assertEquals(0, parsed.getValue("op").jsonPrimitive.int)
        assertEquals(5, parsed.getValue("s").jsonPrimitive.long)
        assertEquals("CANARY_PING", parsed.getValue("t").jsonPrimitive.content)
        assertEquals(ping, ProtocolJson.decodeFromJsonElement(CanaryPingDto.serializer(), parsed.getValue("d")))
    }

    @Test
    fun `every server frame has the keys op and d and s and t`() {
        assertEquals("""{"op":10,"d":{"heartbeat_interval":41250},"s":null,"t":null}""", GatewayCodec.hello(41_250))
        assertEquals("""{"op":11,"d":null,"s":null,"t":null}""", GatewayCodec.heartbeatAck())
        assertEquals("""{"op":9,"d":false,"s":null,"t":null}""", GatewayCodec.invalidSession(resumable = false))
        assertEquals("""{"op":9,"d":true,"s":null,"t":null}""", GatewayCodec.invalidSession(resumable = true))
        assertEquals("""{"op":7,"d":null,"s":null,"t":null}""", GatewayCodec.reconnect())
    }
}
