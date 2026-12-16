package org.voidchat.common.testing

import org.junit.jupiter.api.Test
import org.yaml.snakeyaml.Yaml
import java.net.ServerSocket
import java.nio.file.Path
import java.nio.file.Paths
import java.util.UUID
import java.util.concurrent.CompletableFuture
import java.util.concurrent.TimeUnit
import kotlin.io.path.readText
import kotlin.test.assertEquals
import kotlin.test.assertTrue
import kotlin.test.fail

/** deploy/compose.yaml: same images as the test fixtures, and everything comes up healthy. */
class ComposeTest {
    private val deploy: Path =
        Paths.get(requireNotNull(System.getProperty("voidchat.deploy")) { "voidchat.deploy is set by the Gradle test task" })
    private val composeFile = deploy.resolve("compose.yaml")

    @Test
    fun `uses the same image tags as the test fixtures`() {
        assertEquals(Images.byComposeService, composeImages(composeFile.readText(), profile = null))
    }

    @Test
    fun `the observability profile stays out of a default up, and pins its image tags`() {
        val project = "voidchat-test-${UUID.randomUUID().toString().take(8)}"

        val byDefault = compose(project, emptyMap(), "config", "--services")
        val withProfile = compose(project, emptyMap(), "--profile", OBSERVABILITY, "config", "--services")

        assertEquals(0, byDefault.exitCode, byDefault.output)
        assertEquals(0, withProfile.exitCode, withProfile.output)
        assertEquals(Images.byComposeService.keys, byDefault.services())
        val images = composeImages(composeFile.readText(), profile = OBSERVABILITY)
        assertEquals(setOf("otel-collector", "prometheus", "tempo", "grafana"), images.keys)
        assertEquals(Images.byComposeService.keys + images.keys, withProfile.services())
        assertEquals(emptyMap(), images.filterValues { !isPinned(it) }, "Images without a pinned version")
    }

    @Test
    fun `brings postgres, kafka and redis up to healthy`() {
        // Its own project name and free host ports, so it does not touch a compose stack already running here.
        val project = "voidchat-test-${UUID.randomUUID().toString().take(8)}"
        val ports = listOf("POSTGRES_PORT", "KAFKA_PORT", "REDIS_PORT").associateWith { freePort().toString() }
        try {
            val up = compose(project, ports, "up", "--detach", "--wait", "--wait-timeout", "120")
            assertEquals(0, up.exitCode, up.output)

            val databases =
                compose(
                    project,
                    ports,
                    "exec",
                    "-T",
                    "postgres",
                    "psql",
                    "-U",
                    "voidchat",
                    "-d",
                    "postgres",
                    "-Atc",
                    "SELECT datname FROM pg_database",
                )
            assertTrue(SERVICE_DATABASES.all { it in databases.output.lines() }, databases.output)

            val health = compose(project, ports, "ps", "--format", "{{.Service}} {{.Health}}")
            assertEquals(
                setOf("postgres healthy", "kafka healthy", "redis healthy"),
                health.output
                    .lines()
                    .filter(String::isNotBlank)
                    .toSet(),
            )
        } finally {
            compose(project, ports, "down", "--volumes", "--timeout", "5")
        }
    }

    private data class Run(
        val exitCode: Int,
        val output: String,
    ) {
        /** The output as a set of service names, one per line. */
        fun services(): Set<String> = output.lines().filter(String::isNotBlank).toSet()
    }

    private fun compose(
        project: String,
        env: Map<String, String>,
        vararg args: String,
    ): Run {
        val process =
            ProcessBuilder(listOf("docker", "compose", "--project-name", project, "--file", composeFile.toString()) + args)
                .redirectErrorStream(true)
                .apply { environment().putAll(env) }
                .start()
        // Read on another thread, so the timeout below can fire while the process is still writing.
        val output = CompletableFuture.supplyAsync { process.inputStream.bufferedReader().readText() }
        if (!process.waitFor(3, TimeUnit.MINUTES)) {
            process.destroyForcibly()
            fail("docker compose ${args.joinToString(" ")} did not finish in 3 minutes")
        }
        return Run(process.exitValue(), output.join())
    }

    private fun freePort(): Int = ServerSocket(0).use { it.localPort }

    companion object {
        /** What deploy/postgres/init creates: one database per service that has one. */
        private val SERVICE_DATABASES =
            listOf("canary", "identity", "user", "guild", "messaging", "media", "notification", "moderation", "apps")

        /** The profile of the observability stack. */
        private const val OBSERVABILITY = "observability"

        /**
         * Service name to image, read from a compose file: the services of [profile], or with a null [profile] the
         * services a plain `up` starts, which have none.
         */
        @Suppress("UNCHECKED_CAST")
        fun composeImages(
            yaml: String,
            profile: String?,
        ): Map<String, String> {
            val services = (Yaml().load<Map<String, Any>>(yaml)["services"] as Map<String, Map<String, Any>>)
            return services
                .filterValues { service -> (service["profiles"] as? List<String>).orEmpty() == listOfNotNull(profile) }
                .mapValues { (_, service) -> service.getValue("image").toString() }
        }

        /** Whether [image] names a release by its full version, as `grafana/tempo:2.10.11` does, rather than `latest` or a major version. */
        fun isPinned(image: String): Boolean = PINNED.matches(image)

        private val PINNED = Regex("[^:@\\s]+:v?\\d+\\.\\d+\\.\\d+")
    }
}
