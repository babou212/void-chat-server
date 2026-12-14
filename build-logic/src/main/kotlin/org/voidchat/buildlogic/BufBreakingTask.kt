package org.voidchat.buildlogic

import org.gradle.api.DefaultTask
import org.gradle.api.GradleException
import org.gradle.api.file.ConfigurableFileCollection
import org.gradle.api.file.DirectoryProperty
import org.gradle.api.file.RegularFileProperty
import org.gradle.api.provider.Property
import org.gradle.api.tasks.Input
import org.gradle.api.tasks.InputDirectory
import org.gradle.api.tasks.InputFile
import org.gradle.api.tasks.InputFiles
import org.gradle.api.tasks.Internal
import org.gradle.api.tasks.PathSensitive
import org.gradle.api.tasks.PathSensitivity
import org.gradle.api.tasks.TaskAction
import org.gradle.process.ExecOperations
import org.gradle.work.DisableCachingByDefault
import javax.inject.Inject

/**
 * `buf breaking` of a buf workspace against another revision of it: by default the main branch, in CI the commit
 * before a push. The buf Gradle plugin can only compare against a schema image published to a Maven repository,
 * so this compares against git instead. It has no outputs, so it runs every time: the revision it compares against
 * moves without the sources changing.
 */
@DisableCachingByDefault(because = "The git revision it compares against is not a tracked input")
abstract class BufBreakingTask
    @Inject
    constructor(
        private val exec: ExecOperations,
    ) : DefaultTask() {
        /** The buf executable, as resolved by the buf plugin's `bufTool` configuration. */
        @get:InputFiles
        @get:PathSensitive(PathSensitivity.NONE)
        abstract val buf: ConfigurableFileCollection

        /** The directory holding buf.yaml, which names the modules. buf reads it as the input. */
        @get:Internal
        abstract val workspace: DirectoryProperty

        /** The workspace's buf.yaml. */
        @get:InputFile
        @get:PathSensitive(PathSensitivity.NONE)
        abstract val config: RegularFileProperty

        /** The proto sources in the workspace's modules. */
        @get:InputDirectory
        @get:PathSensitive(PathSensitivity.RELATIVE)
        abstract val protoDir: DirectoryProperty

        /** Where buf runs, so a relative [against] such as `.git#ref=HEAD~1,subdir=shared/proto` is read from here. */
        @get:Internal
        abstract val repository: DirectoryProperty

        /** The same workspace at another revision, such as `.git#branch=main,subdir=shared/proto`. */
        @get:Input
        abstract val against: Property<String>

        @TaskAction
        fun check() {
            val binary = buf.singleFile.also { it.setExecutable(true) }
            val result =
                exec.exec {
                    workingDir = repository.get().asFile
                    commandLine(binary, "breaking", workspace.get().asFile, "--against", against.get())
                    isIgnoreExitValue = true
                }
            when (result.exitValue) {
                0 -> Unit
                BUF_FOUND_ISSUES ->
                    throw GradleException("Breaking protobuf changes against ${against.get()}; see the lines above. Add fields instead.")
                else ->
                    throw GradleException("buf could not compare against ${against.get()} (exit ${result.exitValue}); see the lines above.")
            }
        }

        private companion object {
            /** buf's exit code for "the check ran and found problems"; anything else non-zero is buf failing to run. */
            const val BUF_FOUND_ISSUES = 100
        }
    }
