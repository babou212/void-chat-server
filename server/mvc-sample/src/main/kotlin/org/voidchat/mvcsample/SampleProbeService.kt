package org.voidchat.mvcsample

import org.springframework.stereotype.Service
import org.voidchat.proto.testing.v1.EchoRequest
import org.voidchat.proto.testing.v1.EchoResponse
import org.voidchat.proto.testing.v1.ProbeServiceGrpcKt.ProbeServiceCoroutineImplBase
import org.voidchat.proto.testing.v1.echoResponse

/**
 * The sample's gRPC service: the probe service of shared/proto's test fixtures, of which it answers Echo alone. It runs
 * on the gRPC chassis as in a reactive service, on a Netty server of its own, so it needs a service token with the
 * scope `internal`.
 */
@Service
class SampleProbeService : ProbeServiceCoroutineImplBase() {
    override suspend fun echo(request: EchoRequest): EchoResponse = echoResponse { text = request.text }
}
