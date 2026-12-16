package org.voidchat.common.grpc

import io.grpc.Status
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.voidchat.proto.testing.v1.echoRequest
import org.voidchat.proto.testing.v1.sleepRequest
import java.util.concurrent.TimeUnit
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.TimeSource

class DeadlineTest
    @Autowired
    constructor(
        private val channels: InternalChannels,
        private val tokens: ServiceTokenCache,
    ) : GrpcChassisTest() {
        @Test
        fun `a call that outlives the default deadline fails DEADLINE_EXCEEDED within the deadline plus 50 ms`() =
            runBlocking<Unit> {
                val stub = internalProbe(channels)
                awaitServiceToken(tokens)
                stub.echo(echoRequest { text = "warm-up" })

                val started = TimeSource.Monotonic.markNow()
                expectStatus(Status.Code.DEADLINE_EXCEEDED) { stub.sleep(sleepRequest { millis = 1000 }) }
                val elapsed = started.elapsedNow()

                assertTrue(elapsed < 300.milliseconds, "DEADLINE_EXCEEDED after $elapsed")
            }

        @Test
        fun `a deadline the caller sets replaces the default`() =
            runBlocking<Unit> {
                val stub = internalProbe(channels)
                awaitServiceToken(tokens)

                stub.withDeadlineAfter(2, TimeUnit.SECONDS).sleep(sleepRequest { millis = 500 })
            }
    }
