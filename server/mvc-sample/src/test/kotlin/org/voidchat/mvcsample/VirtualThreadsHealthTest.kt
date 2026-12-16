package org.voidchat.mvcsample

import com.zaxxer.hikari.HikariDataSource
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.boolean
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.test.web.server.LocalServerPort
import org.springframework.core.env.Environment
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.voidchat.common.testing.eventually
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.util.concurrent.CompletableFuture
import java.util.concurrent.TimeUnit
import javax.sql.DataSource
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.seconds
import kotlin.time.measureTimedValue
import kotlin.time.toJavaDuration

private const val POOL_SIZE = 10
private const val REQUESTS = 200

/**
 * A servlet service on virtual threads stays responsive while far more requests wait on the database than it has
 * connections: 200 requests, each holding a connection for 3 s, against a pool of 10. On platform threads, Tomcat's
 * 200 workers would all be waiting, and the health check would queue behind them.
 */
@SpringBootTest(
    classes = [MvcSampleApplication::class],
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = [
        "spring.datasource.hikari.maximum-pool-size=$POOL_SIZE",
        // The last of the 200 waits for 19 rounds of 3 s before it gets a connection.
        "spring.datasource.hikari.connection-timeout=120000",
    ],
)
class VirtualThreadsHealthTest
    @Autowired
    constructor(
        @LocalServerPort port: Int,
        private val environment: Environment,
        dataSource: DataSource,
    ) {
        private val baseUrl = "http://localhost:$port"
        private val hikari = dataSource.unwrap(HikariDataSource::class.java)

        @Test
        fun `the environment has virtual threads enabled`() {
            assertEquals(true, environment.getProperty("spring.threads.virtual.enabled", Boolean::class.java))
        }

        @Test
        fun `liveness answers within 1 s while 200 requests wait on a pool of 10 connections`() {
            val slow = (1..REQUESTS).map { CLIENT.sendAsync(get("/api/v1/slow").build(), HttpResponse.BodyHandlers.ofString()) }

            // All in flight: every connection is busy and every other request is waiting for one. The pool starts with
            // the first request.
            val inFlight =
                runBlocking {
                    eventually(20.seconds) {
                        hikari.hikariPoolMXBean?.let {
                            it.activeConnections == POOL_SIZE &&
                                it.threadsAwaitingConnection == REQUESTS - POOL_SIZE
                        } ==
                            true
                    }
                }
            val pool = hikari.hikariPoolMXBean
            assertTrue(inFlight, "Not all in flight: ${pool?.activeConnections} active, ${pool?.threadsAwaitingConnection} waiting")
            val (liveness, took) =
                measureTimedValue {
                    CLIENT.send(
                        get("/actuator/health/liveness").timeout(1.seconds.toJavaDuration()).build(),
                        HttpResponse.BodyHandlers.ofString(),
                    )
                }
            assertEquals(200, liveness.statusCode())
            assertTrue(took < 1.seconds, "Liveness took $took")
            assertEquals(REQUESTS - POOL_SIZE, pool.threadsAwaitingConnection, "The slow requests were done before liveness answered")

            // And every slow request gets its turn, on a virtual thread.
            CompletableFuture.allOf(*slow.toTypedArray()).get(2, TimeUnit.MINUTES)
            val responses = slow.map { it.join() }
            assertEquals(List(REQUESTS) { 200 }, responses.map { it.statusCode() })
            assertTrue(
                responses.all {
                    Json
                        .parseToJsonElement(it.body())
                        .jsonObject["virtual_thread"]
                        ?.jsonPrimitive
                        ?.boolean == true
                },
            )
        }

        private fun get(path: String): HttpRequest.Builder = HttpRequest.newBuilder(URI.create(baseUrl + path))

        companion object {
            private val CLIENT: HttpClient = HttpClient.newHttpClient()

            @DynamicPropertySource
            @JvmStatic
            fun infra(registry: DynamicPropertyRegistry) = registerInfra(registry)
        }
    }
