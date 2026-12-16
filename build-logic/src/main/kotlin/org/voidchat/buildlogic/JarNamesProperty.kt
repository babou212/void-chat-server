package org.voidchat.buildlogic

import org.gradle.api.file.FileCollection
import org.gradle.api.tasks.Classpath
import org.gradle.api.tasks.Input
import org.gradle.process.CommandLineArgumentProvider

/**
 * Passes the file names of [jars], comma-separated, to a test JVM as the system property [name], so a test can check
 * what a module ships (its runtime classpath) rather than what its tests run with. The jars are a task input.
 */
class JarNamesProperty(
    @get:Input val name: String,
    @get:Classpath val jars: FileCollection,
) : CommandLineArgumentProvider {
    override fun asArguments(): List<String> = listOf("-D$name=${jars.files.joinToString(",") { it.name }}")
}
