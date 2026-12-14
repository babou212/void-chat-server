package org.voidchat.buildlogic

import org.gradle.api.DefaultTask
import org.gradle.api.GradleException
import org.gradle.api.file.ConfigurableFileCollection
import org.gradle.api.file.DirectoryProperty
import org.gradle.api.file.RegularFileProperty
import org.gradle.api.provider.ListProperty
import org.gradle.api.tasks.CacheableTask
import org.gradle.api.tasks.IgnoreEmptyDirectories
import org.gradle.api.tasks.Input
import org.gradle.api.tasks.InputFiles
import org.gradle.api.tasks.Internal
import org.gradle.api.tasks.OutputFile
import org.gradle.api.tasks.PathSensitive
import org.gradle.api.tasks.PathSensitivity
import org.gradle.api.tasks.TaskAction

/** A line of a file that matches a forbidden pattern. */
data class Mention(
    val path: String,
    val line: Int,
    val text: String,
) {
    override fun toString() = "$path:$line: ${text.trim()}"
}

/** Every line of [text] that matches one of [patterns], tagged with [path]. Pure, so the task only reads and reports. */
fun mentions(
    path: String,
    text: String,
    patterns: List<Regex>,
): List<Mention> =
    text
        .lineSequence()
        .withIndex()
        .filter { (_, line) -> patterns.any { it.containsMatchIn(line) } }
        .map { (index, line) -> Mention(path, index + 1, line) }
        .toList()

/** Fails the build when any file in [sources] mentions a forbidden term. Patterns match case-insensitively. */
@CacheableTask
abstract class ForbiddenTermsCheck : DefaultTask() {
    @get:InputFiles
    @get:IgnoreEmptyDirectories
    @get:PathSensitive(PathSensitivity.RELATIVE)
    abstract val sources: ConfigurableFileCollection

    /** Paths in the report are relative to this directory. */
    @get:Internal
    abstract val root: DirectoryProperty

    @get:Input
    abstract val patterns: ListProperty<String>

    @get:OutputFile
    abstract val report: RegularFileProperty

    @TaskAction
    fun check() {
        val rootDir = root.get().asFile
        val regexes = patterns.get().map { Regex(it, RegexOption.IGNORE_CASE) }
        val found =
            sources.files
                .sorted()
                .flatMap { file -> mentions(file.relativeTo(rootDir).invariantSeparatorsPath, file.readText(), regexes) }
        report.get().asFile.writeText(found.joinToString(separator = "\n", postfix = "\n"))
        if (found.isNotEmpty()) {
            throw GradleException(
                "The repository must never mention these terms (see voidchat.repository.gradle.kts):\n" +
                    found.joinToString(separator = "\n") { "  $it" },
            )
        }
    }
}
