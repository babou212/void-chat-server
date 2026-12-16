package org.voidchat.common.grpc

import io.grpc.MethodDescriptor
import io.grpc.ServiceDescriptor
import io.grpc.Status
import io.grpc.protobuf.ProtoUtils
import org.voidchat.proto.testing.v1.EchoRequest
import org.voidchat.proto.testing.v1.EchoResponse
import org.voidchat.proto.testing.v1.ProbeServiceGrpc
import kotlin.test.Test
import kotlin.test.assertEquals

/** The client's rules, without a call: what counts against a target's breaker, and which methods are retried. */
class ClientRulesTest {
    @Test
    fun `outages and bugs count against the target, domain and security errors do not`() {
        assertEquals(
            setOf(Status.Code.UNAVAILABLE, Status.Code.DEADLINE_EXCEEDED, Status.Code.INTERNAL, Status.Code.UNKNOWN),
            Status.Code.entries
                .filter(::isTargetFailure)
                .toSet(),
        )
    }

    @Test
    fun `only methods without side effects get a retry policy, for UNAVAILABLE only`() {
        val config = retryServiceConfig(listOf(ProbeServiceGrpc.getServiceDescriptor()))

        val methodConfig = (config["methodConfig"] as List<*>).single() as Map<*, *>
        assertEquals(
            setOf(
                mapOf("service" to "voidchat.testing.v1.ProbeService", "method" to "Echo"),
                mapOf(
                    "service" to "voidchat.testing.v1.ProbeService",
                    "method" to "Sleep",
                ),
            ),
            (methodConfig["name"] as List<*>).toSet(),
        )
        val retryPolicy = methodConfig["retryPolicy"] as Map<*, *>
        assertEquals(2.0, retryPolicy["maxAttempts"])
        assertEquals(listOf("UNAVAILABLE"), retryPolicy["retryableStatusCodes"])
    }

    @Test
    fun `a service without such methods gets no service config`() {
        val unsafe =
            MethodDescriptor
                .newBuilder(
                    ProtoUtils.marshaller(EchoRequest.getDefaultInstance()),
                    ProtoUtils.marshaller(EchoResponse.getDefaultInstance()),
                ).setType(MethodDescriptor.MethodType.UNARY)
                .setFullMethodName("voidchat.testing.v1.Unsafe/Write")
                .build()

        assertEquals(emptyMap(), retryServiceConfig(listOf(ServiceDescriptor("voidchat.testing.v1.Unsafe", unsafe))))
    }
}
