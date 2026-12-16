package org.voidchat.proto

import org.junit.jupiter.api.Test
import org.voidchat.proto.testing.v1.ProbeServiceGrpc
import org.voidchat.proto.testing.v1.ProbeServiceGrpcKt
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/**
 * Every proto service gets grpc-java's classes and grpc-kotlin's coroutine stubs, and a method's idempotency level
 * reaches its descriptor, where the gRPC chassis reads which methods it may retry.
 */
class GrpcStubsTest {
    @Test
    fun `a method without side effects is safe and one with them is not`() {
        assertTrue(ProbeServiceGrpc.getEchoMethod().isSafe)
        assertTrue(ProbeServiceGrpc.getSleepMethod().isSafe)
        assertFalse(ProbeServiceGrpc.getRecordMethod().isSafe)
    }

    @Test
    fun `the coroutine stub and server base are generated`() {
        assertEquals("ProbeServiceCoroutineStub", ProbeServiceGrpcKt.ProbeServiceCoroutineStub::class.simpleName)
        assertEquals("ProbeServiceCoroutineImplBase", ProbeServiceGrpcKt.ProbeServiceCoroutineImplBase::class.simpleName)
        assertEquals("voidchat.testing.v1.ProbeService", ProbeServiceGrpcKt.SERVICE_NAME)
    }
}
