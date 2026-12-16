package org.voidchat.common.grpc

import io.opentelemetry.api.trace.SpanKind
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.voidchat.common.testing.eventually
import org.voidchat.proto.testing.v1.echoRequest
import java.util.UUID
import kotlin.test.assertEquals
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.seconds

class GrpcTraceTest
    @Autowired
    constructor(
        private val channels: InternalChannels,
        private val tokens: ServiceTokenCache,
        private val spans: ExportedSpans,
    ) : GrpcChassisTest() {
        @Test
        fun `the trace id is the same on both sides of a call`() =
            runBlocking<Unit> {
                val stub = internalProbe(channels)
                awaitServiceToken(tokens)

                val response = stub.echo(echoRequest { text = "trace-${UUID.randomUUID()}" })
                val ofTrace = { spans.all().filter { it.traceId == response.traceId } }

                assertTrue(response.traceId.isNotEmpty(), "The server handled the call outside a span")
                assertTrue(
                    eventually(5.seconds) { ofTrace().map { it.kind }.containsAll(listOf(SpanKind.CLIENT, SpanKind.SERVER)) },
                    "${spans.all()}",
                )
                val client = ofTrace().single { it.kind == SpanKind.CLIENT }
                val server = ofTrace().single { it.kind == SpanKind.SERVER }
                assertEquals(response.traceId, client.traceId)
                assertEquals(client.spanId, server.parentSpanId)
            }
    }
