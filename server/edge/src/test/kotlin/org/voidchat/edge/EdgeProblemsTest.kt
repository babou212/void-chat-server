package org.voidchat.edge

import io.netty.handler.timeout.ReadTimeoutException
import org.springframework.http.HttpStatus
import org.springframework.util.unit.DataSize
import org.springframework.web.server.ResponseStatusException
import org.voidchat.common.web.problemOf
import java.io.IOException
import java.net.ConnectException
import java.util.concurrent.TimeoutException
import kotlin.test.Test
import kotlin.test.assertEquals

/** [edgeProblemOf], the rule that turns every error at edge into a problem. */
class EdgeProblemsTest {
    private fun codeOf(error: Throwable): String = edgeProblemOf(error).code

    @Test
    fun `a problem anywhere in the causes wins, even inside an I O failure`() {
        assertEquals(
            EdgeErrorCodes.PAYLOAD_TOO_LARGE,
            codeOf(RuntimeException(IOException(payloadTooLarge(DataSize.ofBytes(1))))),
        )
    }

    @Test
    fun `a timeout of any kind, or a 504, is upstream_timeout`() {
        listOf(
            ResponseStatusException(HttpStatus.GATEWAY_TIMEOUT),
            RuntimeException(ReadTimeoutException.INSTANCE),
            RuntimeException(TimeoutException()),
            org.springframework.cloud.gateway.support
                .TimeoutException("response took too long"),
            // A timeout under a 404 is still a timeout: the service was found and did not answer.
            ResponseStatusException(HttpStatus.NOT_FOUND, null, TimeoutException()),
        ).forEach { assertEquals(EdgeErrorCodes.UPSTREAM_TIMEOUT, codeOf(it), it.toString()) }
    }

    @Test
    fun `a refused or dropped connection, or a 503, is upstream_unavailable`() {
        listOf(
            ConnectException("refused"),
            RuntimeException(IOException("premature close")),
            ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE),
        ).forEach { assertEquals(EdgeErrorCodes.UPSTREAM_UNAVAILABLE, codeOf(it), it.toString()) }
    }

    @Test
    fun `a 404 is unknown_route`() {
        assertEquals(EdgeErrorCodes.UNKNOWN_ROUTE, codeOf(ResponseStatusException(HttpStatus.NOT_FOUND)))
    }

    @Test
    fun `anything else is the chassis's problem`() {
        listOf(IllegalStateException("a bug"), ResponseStatusException(HttpStatus.METHOD_NOT_ALLOWED)).forEach { error ->
            assertEquals(problemOf(error), edgeProblemOf(error))
        }
    }

    @Test
    fun `a cycle of causes ends`() {
        val first = IllegalStateException("first")
        val second = IllegalStateException("second", first)
        first.initCause(second)

        assertEquals(problemOf(first), edgeProblemOf(first))
    }
}
