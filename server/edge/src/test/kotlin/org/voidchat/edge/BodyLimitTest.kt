package org.voidchat.edge

import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.beans.factory.annotation.Value
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.webtestclient.autoconfigure.AutoConfigureWebTestClient
import org.springframework.core.io.buffer.DataBuffer
import org.springframework.core.io.buffer.DefaultDataBufferFactory
import org.springframework.http.HttpStatus
import org.springframework.http.MediaType
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.springframework.test.web.reactive.server.WebTestClient
import reactor.core.publisher.Flux
import java.net.URI
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/** The 1 MB request body limit, for bodies with a Content-Length and for chunked ones. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@AutoConfigureWebTestClient
class BodyLimitTest
    @Autowired
    constructor(
        private val client: WebTestClient,
        @param:Value("\${local.server.port}") private val port: Int,
    ) {
        private fun post(query: String): WebTestClient.RequestBodySpec =
            client
                .post()
                .uri(URI("http://localhost:$port/api/v1/canary/uploads?$query"))
                .headers { it.setBearerAuth(tokenFor()) }
                .contentType(MediaType.APPLICATION_OCTET_STREAM)

        /** [size] bytes in 16 KB chunks, as a stream with no length: the client sends it chunked. */
        private fun chunked(size: Int): Flux<DataBuffer> =
            Flux
                .range(0, (size + CHUNK - 1) / CHUNK)
                .map { index -> DefaultDataBufferFactory.sharedInstance.wrap(ByteArray(minOf(CHUNK, size - index * CHUNK))) }

        @Test
        fun `a 2 MB body with Content-Length is 413 and reaches no upstream`() {
            val query = marker()

            post(
                query,
            ).bodyValue(ByteArray(2 * MEGABYTE)).exchange().expectProblem(HttpStatus.CONTENT_TOO_LARGE, EdgeErrorCodes.PAYLOAD_TOO_LARGE)

            assertTrue(canary.requestsMarked(query).isEmpty())
        }

        @Test
        fun `a 2 MB chunked body is 413`() {
            val query = marker()

            post(
                query,
            ).body(
                chunked(2 * MEGABYTE),
                DataBuffer::class.java,
            ).exchange()
                .expectProblem(HttpStatus.CONTENT_TOO_LARGE, EdgeErrorCodes.PAYLOAD_TOO_LARGE)

            // The service may have seen the start of the stream, but never a whole request.
            assertTrue(canary.requestsMarked(query).all { it.body.size <= MEGABYTE })
        }

        @Test
        fun `a 1 MB body passes, with Content-Length and chunked`() {
            val declared = marker()
            val streamed = marker()

            post(declared)
                .bodyValue(ByteArray(MEGABYTE))
                .exchange()
                .expectStatus()
                .isOk
            post(streamed)
                .body(chunked(MEGABYTE), DataBuffer::class.java)
                .exchange()
                .expectStatus()
                .isOk

            assertEquals(
                MEGABYTE,
                canary
                    .requestsMarked(declared)
                    .single()
                    .body.size,
            )
            assertEquals(
                MEGABYTE,
                canary
                    .requestsMarked(streamed)
                    .single()
                    .body.size,
            )
        }

        companion object {
            private const val MEGABYTE = 1024 * 1024
            private const val CHUNK = 16 * 1024

            private val canary = StubUpstream.start()

            /** The Redis database of this class's edge. */

            private val redisUrl = isolatedRedisUrl()

            @JvmStatic
            @DynamicPropertySource
            fun edge(registry: DynamicPropertyRegistry) =
                registerEdge(
                    registry,
                    routes = listOf(RouteSpec(id = "canary", paths = listOf("/api/v1/canary/**"), uri = canary.uri)),
                    redisUrl = redisUrl,
                )
        }
    }
