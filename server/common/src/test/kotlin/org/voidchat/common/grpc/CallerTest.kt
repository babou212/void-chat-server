package org.voidchat.common.grpc

import io.grpc.Metadata
import io.grpc.Status
import io.grpc.stub.MetadataUtils
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.grpc.client.GrpcChannelFactory
import org.voidchat.common.testing.TestIssuer
import org.voidchat.proto.testing.v1.recordRequest
import org.voidchat.protocol.Snowflake
import java.util.UUID
import kotlin.test.assertEquals

class CallerTest
    @Autowired
    constructor(
        private val channels: GrpcChannelFactory,
        private val ledger: ProbeLedger,
    ) : GrpcChassisTest() {
        private val issuer = TestIssuer.shared

        @Test
        fun `the handler sees the caller the client attached`() =
            runBlocking<Unit> {
                val text = "caller-${UUID.randomUUID()}"
                val caller = Caller(Snowflake(4242), "req-${UUID.randomUUID()}")

                probeStub(channels, issuer.serviceToken()).withCaller(caller).record(recordRequest { this.text = text })

                assertEquals(caller, ledger.callerOf(text))
            }

        @Test
        fun `a call without caller metadata reaches the handler with an empty caller`() =
            runBlocking<Unit> {
                val text = "caller-${UUID.randomUUID()}"

                probeStub(channels, issuer.serviceToken()).record(recordRequest { this.text = text })

                assertEquals(Caller(null, null), ledger.callerOf(text))
            }

        @Test
        fun `a call with an invalid acting user id is INVALID_ARGUMENT and never reaches the handler`() =
            runBlocking<Unit> {
                val text = "caller-${UUID.randomUUID()}"
                val stub =
                    probeStub(channels, issuer.serviceToken())
                        .withInterceptors(MetadataUtils.newAttachHeadersInterceptor(metadata(ACTING_USER_ID_KEY to "abc")))

                expectStatus(Status.Code.INVALID_ARGUMENT) { stub.record(recordRequest { this.text = text }) }
                assertEquals(0, ledger.arrivals(text))
            }

        private fun metadata(vararg entries: Pair<Metadata.Key<String>, String>): Metadata =
            Metadata().apply { entries.forEach { (key, value) -> put(key, value) } }
    }
