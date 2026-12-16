package org.voidchat.mvcsample

import arrow.core.Either
import io.grpc.ManagedChannel
import io.grpc.Metadata
import io.grpc.Status
import io.grpc.StatusException
import io.grpc.netty.NettyChannelBuilder
import io.grpc.stub.MetadataUtils
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Test
import org.springframework.boot.builder.SpringApplicationBuilder
import org.springframework.context.ConfigurableApplicationContext
import org.voidchat.common.grpc.GRPC_PORT_OFFSET
import org.voidchat.common.testing.TestIssuer
import org.voidchat.common.testing.eventuallyFound
import org.voidchat.common.web.ServletDefaultsEnvironmentPostProcessor.Companion.GRPC_SERVLET_PROPERTY
import org.voidchat.proto.testing.v1.ProbeServiceGrpcKt.ProbeServiceCoroutineStub
import org.voidchat.proto.testing.v1.echoRequest
import java.net.ServerSocket
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.util.concurrent.TimeUnit
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNotNull
import kotlin.time.Duration.Companion.seconds

/**
 * A servlet service serves gRPC on a Netty server of its own, on the REST port plus [GRPC_PORT_OFFSET], as every
 * reactive service does; Tomcat, on the REST port, serves no gRPC. The service runs as in production: started with its
 * REST port on the command line, so the gRPC port is derived from it.
 */
class GrpcOnOwnPortTest {
    @Test
    fun `gRPC is served on the REST port plus 1000 with a service token, and not on the REST port`() =
        runBlocking<Unit> {
            val restPort = freePortPair()
            startSample(restPort).use { sample ->
                // Not served through Tomcat, even if Spring gRPC's servlet support were on the classpath.
                assertEquals("false", sample.environment.getProperty(GRPC_SERVLET_PROPERTY))
                val echoed = withChannel(restPort + GRPC_PORT_OFFSET) { channel -> probe(channel).echo(echoRequest { text = "own port" }) }
                assertEquals("own port", echoed.text)
                // The chassis's security runs on that Netty server: a call without a service token is refused.
                val anonymous =
                    withChannel(restPort + GRPC_PORT_OFFSET) { channel ->
                        assertFailsWith<StatusException> { ProbeServiceCoroutineStub(channel).echo(echoRequest { text = "no token" }) }
                    }
                assertEquals(Status.Code.UNAUTHENTICATED, anonymous.status.code, anonymous.toString())

                // Tomcat speaks no HTTP/2 there, so the call fails in transport, before any security could answer it.
                val onRestPort =
                    withChannel(restPort) { channel ->
                        assertFailsWith<StatusException> { probe(channel).echo(echoRequest { text = "rest port" }) }
                    }
                assertEquals(Status.Code.UNAVAILABLE, onRestPort.status.code, onRestPort.toString())
            }
        }

    @Test
    fun `the latency of every gRPC method is on the prometheus endpoint, from Spring gRPC's observations`() =
        runBlocking<Unit> {
            val restPort = freePortPair()
            startSample(restPort).use {
                withChannel(restPort + GRPC_PORT_OFFSET) { channel -> probe(channel).echo(echoRequest { text = "timed" }) }

                val timed =
                    eventuallyFound(10.seconds) {
                        scrape(restPort).lines().find { it.startsWith("grpc_server_seconds_count") && "rpc_method=\"Echo\"" in it }
                    }
                assertNotNull(timed, "No gRPC server timer for Echo")
            }
        }

    /** The prometheus endpoint of the sample on [restPort]. */
    private fun scrape(restPort: Int): String =
        HttpClient.newHttpClient().use { client ->
            client
                .send(
                    HttpRequest.newBuilder(URI.create("http://localhost:$restPort/actuator/prometheus")).build(),
                    HttpResponse.BodyHandlers.ofString(),
                ).body()
        }

    /** mvc-sample on the test infrastructure, trusting [TestIssuer.shared], with its REST port set to [restPort]. */
    private fun startSample(restPort: Int): ConfigurableApplicationContext =
        SpringApplicationBuilder(MvcSampleApplication::class.java)
            .run(
                *(infraProperties() + TestIssuer.shared.properties() + ("server.port" to restPort.toString()))
                    .map { (name, value) -> "--$name=$value" }
                    .toTypedArray(),
            )

    /** A probe stub on [channel] that sends a service token from [TestIssuer.shared], with a deadline of [CALL_TIMEOUT_SECONDS]. */
    private fun probe(channel: ManagedChannel): ProbeServiceCoroutineStub {
        val headers = Metadata().apply { put(AUTHORIZATION, "Bearer ${TestIssuer.shared.serviceToken()}") }
        return ProbeServiceCoroutineStub(channel)
            .withInterceptors(MetadataUtils.newAttachHeadersInterceptor(headers))
            .withDeadlineAfter(CALL_TIMEOUT_SECONDS, TimeUnit.SECONDS)
    }

    /** Runs [block] with a plaintext Netty channel to [port] on this machine, shut down afterwards. */
    private suspend fun <A> withChannel(
        port: Int,
        block: suspend (ManagedChannel) -> A,
    ): A {
        val channel = NettyChannelBuilder.forAddress("localhost", port).usePlaintext().build()
        return try {
            block(channel)
        } finally {
            channel.shutdownNow().awaitTermination(CALL_TIMEOUT_SECONDS, TimeUnit.SECONDS)
        }
    }

    private companion object {
        const val CALL_TIMEOUT_SECONDS = 10L
        const val MAX_PORT = 65535
        val AUTHORIZATION: Metadata.Key<String> = Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER)

        /** A free REST port whose gRPC port is free too. */
        fun freePortPair(): Int =
            generateSequence { freePort() }
                .first { port -> port + GRPC_PORT_OFFSET <= MAX_PORT && isFree(port + GRPC_PORT_OFFSET) }

        fun freePort(): Int = ServerSocket(0).use { it.localPort }

        fun isFree(port: Int): Boolean = Either.catch { ServerSocket(port).close() }.isRight()
    }
}
