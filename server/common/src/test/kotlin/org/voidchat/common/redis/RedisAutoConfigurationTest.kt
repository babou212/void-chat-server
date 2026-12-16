package org.voidchat.common.redis

import io.lettuce.core.RedisClient
import io.lettuce.core.api.StatefulRedisConnection
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.springframework.boot.autoconfigure.AutoConfigurations
import org.springframework.boot.test.context.FilteredClassLoader
import org.springframework.boot.test.context.runner.ApplicationContextRunner
import org.springframework.context.ApplicationContext
import org.testcontainers.containers.GenericContainer
import org.testcontainers.containers.wait.strategy.Wait
import org.testcontainers.utility.DockerImageName
import org.voidchat.common.ids.SnowflakeGenerator
import org.voidchat.common.ids.WorkerIdLease
import org.voidchat.common.ids.workerKey
import org.voidchat.common.testing.Images
import org.voidchat.common.testing.TestInfra
import org.voidchat.common.testing.redisUrl
import org.voidchat.protocol.Snowflake
import java.util.UUID
import kotlin.test.assertEquals
import kotlin.test.assertIs
import kotlin.test.assertNotEquals
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.minutes

/** The auto-configuration against two Redis instances: the shared one as the state role and one of its own as the cache role. */
class RedisAutoConfigurationTest {
    /** Asks for each role's connection by its qualifier. */
    class RoleUser(
        @Redis(RedisRole.CACHE) val cache: StatefulRedisConnection<String, String>,
        @Redis(RedisRole.STATE) val state: StatefulRedisConnection<String, String>,
    )

    private val cacheUrl = "redis://${cacheRedis.host}:${cacheRedis.getMappedPort(REDIS_PORT)}"
    private val stateUrl = TestInfra.endpoints.redisUrl()
    private val runner = ApplicationContextRunner().withConfiguration(AutoConfigurations.of(RedisAutoConfiguration::class.java))
    private val bothRoles = runner.withPropertyValues("voidchat.redis.cache.url=$cacheUrl", "voidchat.redis.state.url=$stateUrl")
    private val stateOnly = runner.withPropertyValues("voidchat.redis.state.url=$stateUrl")

    @Test
    fun `leases land on the state instance and nothing is written to the cache one`() {
        withRedis(cacheUrl) { cache -> cache.sync().configResetstat() }
        bothRoles.run { context ->
            val key = "test:roles:${UUID.randomUUID()}"

            val id =
                runBlocking {
                    assertTrue(context.getBean(RedisLeases::class.java).tryAcquire(key, "token", 1.minutes))
                    context.getBean(SnowflakeGenerator::class.java).next()
                }

            val workerLease = workerKey(WorkerIdLease.KEY_PREFIX, Snowflake.workerOf(id))
            withRedis(stateUrl) { state -> assertEquals(listOf(1L, 1L), listOf(key, workerLease).map { state.sync().exists(it) }) }
            withRedis(cacheUrl) { cache ->
                val commands = cache.sync().info("commandstats")
                assertEquals(0L, cache.sync().dbsize())
                assertEquals(emptyList(), WRITES.filter { "cmdstat_$it:" in commands }, "Commands run on the cache instance")
            }
        }
    }

    @Test
    fun `injects each role's connection where its qualifier asks for it`() {
        bothRoles.withBean(RoleUser::class.java).run { context ->
            val user = context.getBean(RoleUser::class.java)

            val expected = listOf(cacheUrl, stateUrl).map { url -> withRedis(url) { serverId(it) } }
            assertNotEquals(expected[0], expected[1])
            assertEquals(expected, listOf(user.cache, user.state).map(::serverId))
        }
    }

    @Test
    fun `gives the worker number back and closes the connections on shutdown`() {
        bothRoles.withBean(RoleUser::class.java).run { context ->
            val user = context.getBean(RoleUser::class.java)
            val worker = context.getBean(WorkerIdLease::class.java).workerId().getOrNull()
            assertNotNull(worker)

            context.close()

            assertEquals(listOf(false, false), listOf(user.cache, user.state).map { it.isOpen })
            withRedis(stateUrl) { state -> assertEquals(0L, state.sync().exists(workerKey(WorkerIdLease.KEY_PREFIX, worker))) }
        }
    }

    @Test
    fun `gives a role without a URL no beans`() {
        runner.run { context ->
            assertNull(context.startupFailure)
            assertEquals(emptyList(), BEANS.filter(context::containsBean))
        }
        runner.withPropertyValues("voidchat.redis.cache.url=$cacheUrl").run { context ->
            assertNull(context.startupFailure)
            assertEquals(listOf("redisClientResources", "cacheRedisClient", "cacheRedisConnection"), BEANS.filter(context::containsBean))
        }
    }

    @Test
    fun `a service makes ids unless it says otherwise`() {
        stateOnly.run { context ->
            assertNull(context.startupFailure)
            assertEquals(mapOf("RedisLeases" to 1, "WorkerIdLease" to 1, "SnowflakeGenerator" to 1), idBeans(context))
        }
    }

    @Test
    fun `voidchat ids enabled set to false leaves out the worker lease and the id generator, but not the leases`() {
        stateOnly.withPropertyValues("voidchat.ids.enabled=false").run { context ->
            assertNull(context.startupFailure)
            assertEquals(mapOf("RedisLeases" to 1, "WorkerIdLease" to 0, "SnowflakeGenerator" to 0), idBeans(context))
            assertEquals(
                listOf("redisClientResources", "stateRedisClient", "stateRedisConnection", "redisLeases"),
                BEANS.filter(context::containsBean),
            )
        }
    }

    @Test
    fun `backs off without Lettuce`() {
        bothRoles.withClassLoader(FilteredClassLoader(RedisClient::class.java)).run { context ->
            assertNull(context.startupFailure)
            assertEquals(emptyList(), BEANS.filter(context::containsBean))
        }
    }

    @Test
    fun `reports lease upkeep to the meter registry when there is one`() {
        bothRoles.withBean(MeterRegistry::class.java, ::SimpleMeterRegistry).run { context ->
            val meters = context.getBean(MeterRegistry::class.java)

            assertIs<MicrometerLeaseTelemetry>(context.getBean(LeaseTelemetry::class.java))
            assertEquals(
                1.0,
                meters
                    .find(MicrometerLeaseTelemetry.EVENTS)
                    .tags(MicrometerLeaseTelemetry.LEASE_TAG, WorkerIdLease.LEASE, MicrometerLeaseTelemetry.EVENT_TAG, "acquired")
                    .counter()
                    ?.count(),
            )
        }
    }

    @Test
    fun `works without Micrometer`() {
        bothRoles.withClassLoader(FilteredClassLoader("io.micrometer")).run { context ->
            assertNull(context.startupFailure)
            assertTrue(!context.containsBean("leaseTelemetry"))
            assertNotNull(runBlocking { context.getBean(SnowflakeGenerator::class.java).next() })
        }
    }

    companion object {
        private const val REDIS_PORT = 6379

        /** Commands that write; none may reach the cache instance. */
        private val WRITES = listOf("set", "eval", "evalsha", "pexpire", "del")

        private val BEANS =
            listOf(
                "redisClientResources",
                "cacheRedisClient",
                "cacheRedisConnection",
                "stateRedisClient",
                "stateRedisConnection",
                "redisLeases",
                "workerIdLease",
                "snowflakeGenerator",
            )

        /** A second Redis next to the shared one, so the two roles can be told apart. */
        private val cacheRedis: GenericContainer<*> =
            GenericContainer(DockerImageName.parse(Images.REDIS))
                .withExposedPorts(REDIS_PORT)
                .waitingFor(Wait.forLogMessage(".*Ready to accept connections.*\\n", 1))

        @JvmStatic
        @BeforeAll
        fun startCacheRedis() = cacheRedis.start()

        @JvmStatic
        @AfterAll
        fun stopCacheRedis() = cacheRedis.stop()

        /** How many beans [context] has of the leases, the worker lease and the id generator, by type. */
        private fun idBeans(context: ApplicationContext): Map<String, Int> =
            listOf(RedisLeases::class.java, WorkerIdLease::class.java, SnowflakeGenerator::class.java)
                .associate { type -> type.simpleName to context.getBeanNamesForType(type).size }

        /** The run id of the server behind [connection]: unique to each Redis server. */
        private fun serverId(connection: StatefulRedisConnection<String, String>): String =
            connection
                .sync()
                .info("server")
                .lineSequence()
                .first { it.startsWith("run_id:") }
                .trim()
    }
}
