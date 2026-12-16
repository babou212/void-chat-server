package org.voidchat.protocol

import kotlinx.serialization.Serializable
import org.voidchat.protocol.gateway.ReadyDto
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.time.Instant

class ProtocolJsonTest {
    @Serializable
    private data class Stamped(
        val createdAt: Instant,
        val ownerId: Snowflake,
    )

    @Test
    fun `names are snake_case and ids are strings`() {
        val ready = ReadyDto(sessionId = "0f1e2d3c", resumeUrl = "ws://localhost:8090/gateway", userId = Snowflake(81_384_788_765_712_384))

        assertEquals(
            """{"session_id":"0f1e2d3c","resume_url":"ws://localhost:8090/gateway","user_id":"81384788765712384"}""",
            ProtocolJson.encodeToString(ReadyDto.serializer(), ready),
        )
    }

    @Test
    fun `instants are ISO-8601 text`() {
        val stamped = Stamped(createdAt = Instant.parse("2026-12-15T10:15:30.250Z"), ownerId = Snowflake(7))
        val json = """{"created_at":"2026-12-15T10:15:30.250Z","owner_id":"7"}"""

        assertEquals(json, ProtocolJson.encodeToString(Stamped.serializer(), stamped))
        assertEquals(stamped, ProtocolJson.decodeFromString(Stamped.serializer(), json))
    }

    @Test
    fun `unknown keys are ignored`() {
        val json = """{"session_id":"a","resume_url":"ws://node","user_id":"1","added_later":{"x":[1,2]}}"""

        assertEquals(ReadyDto("a", "ws://node", Snowflake(1)), ProtocolJson.decodeFromString(ReadyDto.serializer(), json))
    }

    @Test
    fun `a problem leaves out the optional fields it does not have`() {
        val problem = ProblemBody(type = "about:blank", title = "Unauthorized", status = 401, code = "unauthenticated")

        assertEquals(
            """{"type":"about:blank","title":"Unauthorized","status":401,"code":"unauthenticated"}""",
            ProtocolJson.encodeToString(ProblemBody.serializer(), problem),
        )
    }

    @Test
    fun `a rate-limit problem says when to retry and whether the limit is global`() {
        val problem =
            ProblemBody(
                type = "about:blank",
                title = "Too Many Requests",
                status = 429,
                code = "rate_limited",
                retryAfter = 0.25,
                global = false,
            )
        val json = ProtocolJson.encodeToString(ProblemBody.serializer(), problem)

        assertEquals(
            """{"type":"about:blank","title":"Too Many Requests","status":429,"code":"rate_limited","retry_after":0.25,"global":false}""",
            json,
        )
        assertEquals(problem, ProtocolJson.decodeFromString(ProblemBody.serializer(), json))
    }

    @Test
    fun `a validation problem lists its fields`() {
        val problem =
            ProblemBody(
                type = "about:blank",
                title = "Bad Request",
                status = 400,
                code = "validation_failed",
                detail = "Some fields are invalid.",
                instance = "/api/v1/users/@me",
                errors = listOf(FieldError(pointer = "#/username", code = "too_long", detail = "At most 32 characters.")),
            )
        val json = ProtocolJson.encodeToString(ProblemBody.serializer(), problem)

        assertEquals(
            """{"type":"about:blank","title":"Bad Request","status":400,"code":"validation_failed","detail":"Some fields are invalid.",""" +
                """"instance":"/api/v1/users/@me","errors":[{"pointer":"#/username","code":"too_long","detail":"At most 32 characters."}]}""",
            json,
        )
        assertEquals(problem, ProtocolJson.decodeFromString(ProblemBody.serializer(), json))
    }
}
