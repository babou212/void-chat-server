package org.voidchat.common.grpc

import io.grpc.Status
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.voidchat.common.grpc.ProbeService.Companion.UNAVAILABLE_ONCE
import org.voidchat.proto.testing.v1.ProbeServiceGrpc
import org.voidchat.proto.testing.v1.echoRequest
import org.voidchat.proto.testing.v1.recordRequest
import java.util.UUID
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertSame

class RetryTest
    @Autowired
    constructor(
        private val channels: InternalChannels,
        private val tokens: ServiceTokenCache,
        private val ledger: ProbeLedger,
    ) : GrpcChassisTest() {
        @Test
        fun `a method without side effects that fails with UNAVAILABLE is tried a second time`() =
            runBlocking<Unit> {
                val stub = internalProbe(channels)
                awaitServiceToken(tokens)
                val text = "$UNAVAILABLE_ONCE${UUID.randomUUID()}"

                val response = stub.echo(echoRequest { this.text = text })

                assertEquals(text, response.text)
                assertEquals(2, ledger.arrivals(text))
            }

        @Test
        fun `a target's channel is made once, and asking for it with other services is a bug`() {
            val target = "cached-${UUID.randomUUID()}"
            val first = channels.channel(target, ProbeServiceGrpc.getServiceDescriptor())

            assertSame(first, channels.channel(target, ProbeServiceGrpc.getServiceDescriptor()))
            assertFailsWith<IllegalStateException> { channels.channel(target) }
        }

        @Test
        fun `a method with side effects is tried once`() =
            runBlocking<Unit> {
                val stub = internalProbe(channels)
                awaitServiceToken(tokens)
                val text = "$UNAVAILABLE_ONCE${UUID.randomUUID()}"

                expectStatus(Status.Code.UNAVAILABLE) { stub.record(recordRequest { this.text = text }) }

                assertEquals(1, ledger.arrivals(text))
            }
    }
