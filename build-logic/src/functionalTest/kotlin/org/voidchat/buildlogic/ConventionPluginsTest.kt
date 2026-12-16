package org.voidchat.buildlogic

import org.gradle.testkit.runner.GradleRunner
import org.gradle.testkit.runner.TaskOutcome
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.Test
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.Paths
import kotlin.io.path.readText
import kotlin.io.path.writeText
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/**
 * Real Gradle builds of the fixture project in src/functionalTest/fixture, which applies the convention
 * plugins and nothing else. Each module there has a build file of one plugins line, except server/tomcat, which adds
 * the servlet container a WebFlux service must not have.
 */
class ConventionPluginsTest {
    @Test
    fun `a library gets JDK 25, JUnit and ktlint with no configuration of its own`() {
        val result = gradle(":lib:build").build()

        assertEquals(TaskOutcome.SUCCESS, result.task(":lib:ktlintMainSourceSetCheck")?.outcome)
        assertEquals(TaskOutcome.SUCCESS, result.task(":lib:test")?.outcome)
        // The test inside asserts that it runs on JDK 25; the report proves JUnit found and ran it.
        assertPassed(testReport("lib", "org.voidchat.lib.ToolchainTest"))
    }

    @Test
    fun `a library ships only the Kotlin standard library and Arrow`() {
        val modules = modulesIn(gradle(":lib:dependencies", "--configuration", "runtimeClasspath").build().output)
        val allowed =
            setOf(
                "org.jetbrains.kotlin:kotlin-stdlib",
                // kotlin-stdlib's own dependency.
                "org.jetbrains:annotations",
                // A platform: version alignment only, no jar.
                "org.springframework.boot:spring-boot-dependencies",
            )

        assertTrue("io.arrow-kt:arrow-core" in modules, modules.toString())
        // arrow-core brings a few io.arrow-kt modules of its own; anything from another group is not allowed.
        assertEquals(emptyList(), modules.filterNot { it in allowed || it.startsWith("io.arrow-kt:") })
    }

    @Test
    fun `a ktlint violation fails the build`() {
        val result = gradle(":bad:build").buildAndFail()

        assertEquals(TaskOutcome.FAILED, result.task(":bad:ktlintMainSourceSetCheck")?.outcome)
    }

    @Test
    fun `a service starts an empty Spring Boot application with a health endpoint`() {
        val result = gradle(":server:app:test").build()

        assertEquals(TaskOutcome.SUCCESS, result.task(":server:app:test")?.outcome)
        assertPassed(testReport("server/app", "org.voidchat.app.HealthTest"))
    }

    @Test
    fun `a WebFlux service with tomcat on its runtime classpath fails check`() {
        val result = gradle(":server:tomcat:check").buildAndFail()

        assertEquals(TaskOutcome.FAILED, result.task(":server:tomcat:noServletContainer")?.outcome)
        // The message names the artifact and the path that brought it.
        assertContains(result.output, "org.apache.tomcat.embed:tomcat-embed-core")
        assertContains(result.output, "project ':server:tomcat' -> org.springframework.boot:spring-boot-starter-tomcat:")
    }

    @Test
    fun `the fixture WebFlux service passes noServletContainer`() {
        val result = gradle(":server:app:noServletContainer").build()

        assertEquals(TaskOutcome.SUCCESS, result.task(":server:app:noServletContainer")?.outcome)
    }

    @Test
    fun `an MVC fixture service builds and its health test passes`() {
        val result = gradle(":server:mvc:build", ":runner:printMvcJar").build()

        assertEquals(TaskOutcome.SUCCESS, result.task(":server:mvc:test")?.outcome)
        assertPassed(testReport("server/mvc", "org.voidchat.mvc.HealthTest"))
        // An MVC service runs Tomcat, so the WebFlux-only check is not part of its build.
        assertEquals(null, result.task(":server:mvc:noServletContainer"))
        // Its boot jar is published like a WebFlux service's, for server/e2e.
        assertContains(result.output, "Resolved: [mvc.jar]")
    }

    @Test
    fun `another module resolves a service's boot jar, and the jar is built first`() {
        val result = gradle(":runner:printAppJar").build()

        assertEquals(TaskOutcome.SUCCESS, result.task(":server:app:bootJar")?.outcome)
        // Only the boot jar: not the plain jar, and nothing from the service's runtime classpath.
        assertContains(result.output, "Resolved: [app.jar]")
    }

    @Test
    fun `a renumbered field fails the breaking-change check against main, and an added field does not`() {
        git("init", "--quiet", "--initial-branch=main")
        git("add", "--all")
        git("-c", "user.name=test", "-c", "user.email=test@example.org", "commit", "--quiet", "--message=contracts")
        val contracts = fixture.resolve("proto/src/main/proto/fixture/v1/events.proto")
        val committed = contracts.readText()
        try {
            contracts.writeText(committed.replace("string text = 2;", "string text = 2;\n  string note = 3;"))
            val added = gradle(":proto:bufBreakingAgainstMain").build()
            assertEquals(TaskOutcome.SUCCESS, added.task(":proto:bufBreakingAgainstMain")?.outcome)

            contracts.writeText(committed.replace("string text = 2;", "string text = 3;"))
            val renumbered = gradle(":proto:bufBreakingAgainstMain").buildAndFail()
            assertEquals(TaskOutcome.FAILED, renumbered.task(":proto:bufBreakingAgainstMain")?.outcome)
            assertContains(renumbered.output, "Previously present field \"2\" with name \"text\"")
        } finally {
            contracts.writeText(committed)
        }
    }

    companion object {
        private val fixture: Path by lazy { copyFixture(Files.createTempDirectory("voidchat-conventions")) }

        @JvmStatic
        @AfterAll
        fun deleteFixture() {
            fixture.toFile().deleteRecursively()
        }

        private fun copyFixture(target: Path): Path {
            pathProperty("voidchat.fixture").toFile().copyRecursively(target.toFile())
            pathProperty("voidchat.catalog").toFile().copyTo(target.resolve("gradle/libs.versions.toml").toFile())
            return target
        }

        private fun gradle(vararg tasks: String): GradleRunner =
            GradleRunner
                .create()
                .withProjectDir(fixture.toFile())
                .withPluginClasspath()
                .withArguments(
                    tasks.toList() +
                        listOf(
                            "--stacktrace",
                            // The real build runs with the configuration cache, so the plugins must work with it.
                            "--configuration-cache",
                            // The fixture uses the JDK this test runs on (25) instead of downloading one.
                            "-Porg.gradle.java.installations.paths=${System.getProperty("java.home")}",
                            "-Porg.gradle.java.installations.auto-download=false",
                        ),
                )

        private fun git(vararg args: String) {
            val process =
                ProcessBuilder(listOf("git") + args)
                    .directory(fixture.toFile())
                    .redirectErrorStream(true)
                    .start()
            val output = process.inputStream.bufferedReader().readText()
            check(process.waitFor() == 0) { "git ${args.joinToString(" ")} failed: $output" }
        }

        private fun pathProperty(name: String): Path =
            Paths.get(requireNotNull(System.getProperty(name)) { "$name is set by the functionalTest task" })

        /** group:artifact of every module in a `dependencies` report, leaving out constraint lines marked (c). */
        private fun modulesIn(report: String): Set<String> =
            report
                .lines()
                .filterNot { it.trimEnd().endsWith("(c)") }
                .mapNotNull { line -> MODULE.find(line)?.let { "${it.groupValues[1]}:${it.groupValues[2]}" } }
                .toSet()

        private val MODULE = Regex("""--- ([\w.-]+):([\w.-]+)""")

        private fun testReport(
            module: String,
            testClass: String,
        ): String = fixture.resolve("$module/build/test-results/test/TEST-$testClass.xml").readText()

        private fun assertPassed(report: String) {
            assertTrue(Regex("""tests="[1-9]""").containsMatchIn(report), report)
            assertTrue("""failures="0"""" in report && """errors="0"""" in report, report)
        }
    }
}
