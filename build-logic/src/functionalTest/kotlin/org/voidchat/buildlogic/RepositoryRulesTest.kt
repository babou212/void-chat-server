package org.voidchat.buildlogic

import org.gradle.testkit.runner.GradleRunner
import org.gradle.testkit.runner.TaskOutcome
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Path
import kotlin.io.path.createDirectories
import kotlin.io.path.writeText
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFalse

/** A real Gradle build of a small repository that applies voidchat.repository. */
class RepositoryRulesTest {
    // Built from parts, so that this file does not contain the term itself.
    private val term = "Dis" + "cord"

    @Test
    fun `a forbidden term fails the build, wherever it is outside build output`(
        @TempDir repository: Path,
    ) {
        repository.write("settings.gradle.kts", "rootProject.name = \"rules\"\n")
        repository.write("build.gradle.kts", "plugins {\n    id(\"voidchat.repository\")\n}\n")
        repository.write("build/generated.txt", "$term\n")
        repository.write("docs/notes.md", "# Notes\n\nLike ${term.uppercase()}, but ours.\n")

        val mentioned = gradle(repository, "check").buildAndFail()
        assertEquals(TaskOutcome.FAILED, mentioned.task(":forbiddenTerms")?.outcome)
        assertContains(mentioned.output, "docs/notes.md:3: Like")
        assertFalse("generated.txt" in mentioned.output, mentioned.output)

        repository.write("docs/notes.md", "# Notes\n\nOurs.\n")
        val clean = gradle(repository, "check").build()
        assertEquals(TaskOutcome.SUCCESS, clean.task(":forbiddenTerms")?.outcome)
    }

    private fun Path.write(
        path: String,
        text: String,
    ) = resolve(path).also { it.parent.createDirectories() }.writeText(text)

    private fun gradle(
        repository: Path,
        vararg tasks: String,
    ): GradleRunner =
        GradleRunner
            .create()
            .withProjectDir(repository.toFile())
            .withPluginClasspath()
            .withArguments(tasks.toList() + listOf("--stacktrace", "--configuration-cache"))
}
