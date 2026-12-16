package org.voidchat.edge

import com.sun.net.httpserver.HttpExchange
import com.sun.net.httpserver.HttpServer
import java.net.InetAddress
import java.net.InetSocketAddress
import java.net.URI
import java.time.Duration
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors

/** One request a [StubUpstream] received, as it arrived: the raw path and query, every header and the body. */
class ReceivedRequest(
    val method: String,
    val rawPath: String,
    val rawQuery: String?,
    val headers: Map<String, List<String>>,
    val body: ByteArray,
) {
    /** The values of header [name], whatever its case. */
    fun header(name: String): List<String> = headers.entries.filter { it.key.equals(name, ignoreCase = true) }.flatMap { it.value }

    fun bodyText(): String = body.decodeToString()
}

/** What a [StubUpstream] does with a request. */
sealed interface StubBehaviour {
    /** Answers [status] with [body] as JSON and [headers], after [delay]. */
    data class Reply(
        val status: Int = 200,
        val body: String = "{}",
        val delay: Duration = Duration.ZERO,
        val headers: Map<String, String> = emptyMap(),
    ) : StubBehaviour

    /** Reads the request, then closes the connection without answering. */
    data object Drop : StubBehaviour
}

/**
 * A service behind edge, for tests: a JDK HTTP server on a free loopback port that records every request it gets
 * and answers as [StubBehaviour] says. The record is the one mutable part: it observes what edge sent.
 */
class StubUpstream private constructor(
    private val server: HttpServer,
    private val executor: ExecutorService,
    private val received: ConcurrentLinkedQueue<ReceivedRequest>,
) : AutoCloseable {
    /** Where edge reaches this stub. */
    val uri: URI = URI("http://localhost:${server.address.port}")

    /** Every request received so far, in arrival order. */
    fun requests(): List<ReceivedRequest> = received.toList()

    /** The requests whose raw query contains [marker]: a test marks its own requests so it can pick them out. */
    fun requestsMarked(marker: String): List<ReceivedRequest> = requests().filter { it.rawQuery.orEmpty().contains(marker) }

    /** Stops listening: edge then finds the port closed. */
    override fun close() {
        server.stop(0)
        executor.shutdownNow()
    }

    companion object {
        /** Room for a burst of connections, as the rate-limit tests send. */
        private const val BACKLOG = 1024

        /** Starts a stub that behaves as [behaviour] says for each request. */
        fun start(behaviour: (ReceivedRequest) -> StubBehaviour = { StubBehaviour.Reply() }): StubUpstream {
            val received = ConcurrentLinkedQueue<ReceivedRequest>()
            val executor = Executors.newVirtualThreadPerTaskExecutor()
            val server = HttpServer.create(InetSocketAddress(InetAddress.getLoopbackAddress(), 0), BACKLOG)
            server.executor = executor
            server.createContext("/") { exchange ->
                val request = exchange.read()
                received.add(request)
                exchange.answer(behaviour(request))
            }
            server.start()
            return StubUpstream(server, executor, received)
        }

        private fun HttpExchange.read(): ReceivedRequest =
            ReceivedRequest(
                method = requestMethod,
                rawPath = requestURI.rawPath,
                rawQuery = requestURI.rawQuery,
                headers = requestHeaders.mapValues { it.value.toList() },
                body = requestBody.use { it.readAllBytes() },
            )

        private fun HttpExchange.answer(behaviour: StubBehaviour) =
            when (behaviour) {
                // Closing before the response headers are sent closes the connection.
                StubBehaviour.Drop -> close()
                is StubBehaviour.Reply -> {
                    Thread.sleep(behaviour.delay)
                    val bytes = behaviour.body.encodeToByteArray()
                    use {
                        responseHeaders.add("Content-Type", "application/json")
                        behaviour.headers.forEach { (name, value) -> responseHeaders.add(name, value) }
                        sendResponseHeaders(behaviour.status, bytes.size.toLong().takeIf { it > 0 } ?: -1)
                        responseBody.use { it.write(bytes) }
                    }
                }
            }
    }
}
