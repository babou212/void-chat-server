package org.voidchat.proto

import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Path
import java.nio.file.Paths
import java.util.concurrent.CompletableFuture
import java.util.concurrent.TimeUnit
import kotlin.io.path.readText
import kotlin.io.path.writeText
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertNotEquals
import kotlin.test.fail

/**
 * The rules in buf.yaml, run by the same buf the build uses, on two copies of the workspace. The build's
 * bufBreakingAgainstMain task runs the same command with the main branch as the other copy.
 */
class BreakingChangeCheckTest {
    private val buf = pathProperty("voidchat.buf").also { it.toFile().setExecutable(true) }
    private val protos = pathProperty("voidchat.protos")
    private val config = pathProperty("voidchat.bufConfig")
    private val pinged = "src/main/proto/voidchat/canary/v1/events.proto"

    @Test
    fun `renumbering a committed field is a breaking change`(
        @TempDir dir: Path,
    ) {
        val changed = copyOfContracts(dir.resolve("changed")).also { edit(it.resolve(pinged), "string text = 3;", "string text = 4;") }

        val result = breaking(changed, against = copyOfContracts(dir.resolve("main")))

        assertNotEquals(0, result.exitCode, result.output)
        assertContains(result.output, "\"3\" with name \"text\"")
    }

    @Test
    fun `adding a field is not`(
        @TempDir dir: Path,
    ) {
        val changed =
            copyOfContracts(dir.resolve("changed")).also {
                edit(it.resolve(pinged), "string text = 3;", "string text = 3;\n  string note = 4;")
            }

        val result = breaking(changed, against = copyOfContracts(dir.resolve("main")))

        assertEquals(0, result.exitCode, result.output)
    }

    private data class Run(
        val exitCode: Int,
        val output: String,
    )

    private fun breaking(
        input: Path,
        against: Path,
    ): Run {
        val process =
            ProcessBuilder(buf.toString(), "breaking", input.toString(), "--against", against.toString())
                .redirectErrorStream(true)
                .start()
        // Read on another thread, so the timeout below can fire while buf is still writing.
        val output = CompletableFuture.supplyAsync { process.inputStream.bufferedReader().readText() }
        if (!process.waitFor(1, TimeUnit.MINUTES)) {
            process.destroyForcibly()
            fail("buf breaking did not finish in a minute")
        }
        return Run(process.exitValue(), output.join())
    }

    /** buf.yaml and src/main/proto, laid out as in shared/proto. */
    private fun copyOfContracts(target: Path): Path {
        protos.toFile().copyRecursively(target.resolve("src/main/proto").toFile())
        config.toFile().copyTo(target.resolve("buf.yaml").toFile())
        return target
    }

    private fun pathProperty(name: String): Path =
        Paths.get(requireNotNull(System.getProperty(name)) { "$name is set by the Gradle test task" })

    private fun edit(
        file: Path,
        old: String,
        new: String,
    ) {
        val text = file.readText()
        check(old in text) { "'$old' is not in $file" }
        file.writeText(text.replace(old, new))
    }
}
