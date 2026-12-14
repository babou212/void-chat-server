package org.voidchat.buildlogic

import org.gradle.api.file.FileCollection
import org.gradle.api.tasks.Input
import org.gradle.api.tasks.InputFiles
import org.gradle.api.tasks.PathSensitive
import org.gradle.api.tasks.PathSensitivity
import org.gradle.process.CommandLineArgumentProvider

/**
 * Passes a file or directory to a test JVM as the system property [name]. Unlike `systemProperty(name, path)` it
 * makes the contents a task input, so editing them reruns the tests, and keeps the absolute path out of the
 * build-cache key.
 */
class PathSystemProperty(
    @get:Input val name: String,
    @get:InputFiles
    @get:PathSensitive(PathSensitivity.RELATIVE)
    val path: FileCollection,
) : CommandLineArgumentProvider {
    override fun asArguments(): List<String> = listOf("-D$name=${path.singleFile.absolutePath}")
}
