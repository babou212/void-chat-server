package org.voidchat.e2e

import arrow.core.left
import arrow.core.right
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.jsonObject
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import org.voidchat.common.testing.TestIssuer
import java.nio.file.Path
import java.util.Base64
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNull
import kotlin.time.Duration.Companion.microseconds
import kotlin.time.Duration.Companion.milliseconds

/** The harness's pure rules and the dev issuer's tokens; no spine is started. */
class HarnessTest {
    @Test
    fun `the median is the middle latency, or the mean of the middle two`() {
        assertEquals(LatencySummary(2.milliseconds, 9.milliseconds), listOf(9, 1, 2).map { it.milliseconds }.summary())
        assertEquals(LatencySummary(2500.microseconds, 4.milliseconds), listOf(4, 1, 3, 2).map { it.milliseconds }.summary())
    }

    @Test
    fun `a service runs its jar with its settings, and its port as server-port, as arguments`() {
        val spec = ServiceSpec("canary", Path.of("/jars/canary.jar"), 8101, mapOf("spring.kafka.bootstrap-servers" to "localhost:9092"))

        assertEquals(
            listOf(
                "/jdk/bin/java",
                "-Xmx512m",
                "-jar",
                "/jars/canary.jar",
                "--spring.kafka.bootstrap-servers=localhost:9092",
                "--server.port=8101",
            ),
            spec.command("/jdk/bin/java"),
        )
    }

    @Test
    fun `a service that exits before it is healthy fails the start with its log`(
        @TempDir logs: Path,
    ) = runBlocking<Unit> {
        val spec = ServiceSpec("missing", logs.resolve("missing.jar"), freePort(), emptyMap())

        val failure = assertFailsWith<IllegalStateException> { ServiceProcess.start(spec, logs = logs) }

        assertContains(failure.message.orEmpty(), "missing on port ${spec.port} exited with 1 before it was healthy")
        assertContains(failure.message.orEmpty(), logs.resolve("missing-${spec.port}.log").toString())
        // The end of the log: java's own complaint about the jar.
        assertContains(failure.message.orEmpty(), "missing.jar")
    }

    @Test
    fun `health is the status field of the actuator's answer`() {
        assertEquals("UP", healthStatus("""{"groups":["liveness","readiness"],"status":"UP"}"""))
        assertNull(healthStatus("Service Unavailable"))
    }

    @Test
    fun `the dev issuer takes positive user ids, and user 1 when given none`() {
        assertEquals(listOf(1L).right(), userIdsOf(emptyList()))
        assertEquals(listOf(7L, 8L).right(), userIdsOf(listOf("7", "8")))
        assertEquals(NotAUserId("x").left(), userIdsOf(listOf("7", "x")))
        assertEquals(NotAUserId("0").left(), userIdsOf(listOf("0")))
    }

    @Test
    fun `dev tokens name identity's address as their issuer, as every service's settings expect`() {
        val payload = TestIssuer.shared.devToken(userId = 1).split('.')[1]
        val claims = Json.parseToJsonElement(Base64.getUrlDecoder().decode(payload).decodeToString()).jsonObject

        assertEquals(JsonPrimitive("http://localhost:8110"), claims["iss"])
        assertEquals(JsonPrimitive("1"), claims["sub"])
    }
}
