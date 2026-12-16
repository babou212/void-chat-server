package org.voidchat.e2e

import arrow.core.Either
import arrow.core.getOrElse
import arrow.core.left
import arrow.core.right
import kotlinx.coroutines.delay
import kotlinx.coroutines.future.await
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.jsonObject
import java.net.ServerSocket
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.nio.file.Path
import java.util.concurrent.TimeUnit
import kotlin.io.path.createDirectories
import kotlin.io.path.readLines
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds
import kotlin.time.TimeMark
import kotlin.time.TimeSource
import kotlin.time.toJavaDuration

/**
 * How to run one service: its [name], used for its log file and in messages, its boot [jar], the HTTP [port] it
 * listens on, and the [settings] it gets as `--name=value` arguments, which take precedence over its application.yaml.
 */
data class ServiceSpec(
    val name: String,
    val jar: Path,
    val port: Int,
    val settings: Map<String, String>,
)

/** Each service's heap is capped, so four of them and the test JVM fit beside the containers. */
val SERVICE_JVM_OPTIONS: List<String> = listOf("-Xmx512m")

/** The command line that runs [this] service on the JVM at [java] with [jvmOptions]. */
fun ServiceSpec.command(
    java: String,
    jvmOptions: List<String> = SERVICE_JVM_OPTIONS,
): List<String> =
    listOf(java) + jvmOptions + listOf("-jar", jar.toString()) +
        (settings + ("server.port" to port.toString())).map { (name, value) -> "--$name=$value" }

/** The `status` of an actuator health response [body], or null when it has none. */
fun healthStatus(body: String): String? =
    Either.catch { (Json.parseToJsonElement(body).jsonObject["status"] as? JsonPrimitive)?.content }.getOrNull()

/** A TCP port that nothing listens on right now, for a service to take. */
fun freePort(): Int = ServerSocket(0).use { it.localPort }

/** Why a service did not come up. */
sealed interface StartFailure {
    /** The process ended, with [exitCode], before it reported UP. */
    data class Exited(
        val exitCode: Int,
    ) : StartFailure

    /** The process still ran, but had not reported UP within [timeout]. */
    data class NotHealthy(
        val timeout: Duration,
    ) : StartFailure
}

/**
 * A service's boot jar running as its own OS process, on the test JVM's own java executable, with its output in
 * [log]. How it runs is fixed by [spec] before it starts; the process is the only thing here with state.
 *
 * [kill] ends it as a crash does, [close] as an operator does. A JVM shutdown hook kills it as well, so a test run that
 * ends early leaves no service behind.
 */
class ServiceProcess private constructor(
    val spec: ServiceSpec,
    val log: Path,
    private val process: Process,
) : AutoCloseable {
    val name: String get() = spec.name

    val port: Int get() = spec.port

    /** Where the service answers HTTP. */
    val url: URI get() = URI("http://localhost:$port")

    /**
     * Kills the process (SIGKILL) and waits until it is gone. Nothing shuts down, so what it holds, such as a gateway
     * node's slot lease, stays until it expires.
     */
    fun kill() {
        process.destroyForcibly()
        process.waitFor(STOP_TIMEOUT.inWholeMilliseconds, TimeUnit.MILLISECONDS)
    }

    /** Asks the service to shut down (SIGTERM, on which Spring stops gracefully), without waiting for it. */
    fun stop() {
        process.destroy()
    }

    /** Stops the service gracefully and waits until it has exited; one still running after [STOP_TIMEOUT] is killed. */
    override fun close() {
        stop()
        if (!process.waitFor(STOP_TIMEOUT.inWholeMilliseconds, TimeUnit.MILLISECONDS)) kill()
    }

    /** The last [lines] lines of the log, for failure messages. */
    fun logTail(lines: Int = LOG_TAIL_LINES): String =
        Either
            .catch { log.readLines().takeLast(lines).joinToString("\n") }
            .getOrElse { error -> "(the log could not be read: $error)" }

    private tailrec suspend fun awaitHealthy(
        deadline: TimeMark,
        timeout: Duration,
    ): Either<StartFailure, Unit> =
        when {
            isHealthy() -> Unit.right()
            !process.isAlive -> StartFailure.Exited(process.exitValue()).left()
            deadline.hasPassedNow() -> StartFailure.NotHealthy(timeout).left()
            else -> {
                delay(HEALTH_POLL_INTERVAL)
                awaitHealthy(deadline, timeout)
            }
        }

    private suspend fun isHealthy(): Boolean =
        Either
            .catch { http.sendAsync(healthRequest(url), HttpResponse.BodyHandlers.ofString()).await() }
            .map { response -> response.statusCode() == HTTP_OK && healthStatus(response.body()) == UP }
            .getOrElse { false }

    private fun describe(failure: StartFailure): String {
        val reason =
            when (failure) {
                is StartFailure.Exited -> "exited with ${failure.exitCode} before it was healthy"
                is StartFailure.NotHealthy -> "was not healthy within ${failure.timeout}"
            }
        return "$name on port $port $reason. Its log is $log and ends with:\n${logTail()}"
    }

    companion object {
        val START_TIMEOUT: Duration = 90.seconds
        val STOP_TIMEOUT: Duration = 30.seconds

        /** build/service-logs in the module's directory, which is the directory Gradle runs the tests in. */
        val LOG_DIRECTORY: Path = Path.of("build", "service-logs").toAbsolutePath()

        private const val LOG_TAIL_LINES = 60
        private const val HTTP_OK = 200
        private const val UP = "UP"
        private val HEALTH_POLL_INTERVAL = 250.milliseconds
        private val HEALTH_REQUEST_TIMEOUT = 2.seconds

        private val http: HttpClient by lazy {
            HttpClient
                .newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(HEALTH_REQUEST_TIMEOUT.toJavaDuration())
                .build()
        }

        /**
         * Starts [spec] and returns once its `/actuator/health` reports UP. If the process exits first, or is not UP
         * within [timeout], it is killed and this throws with the end of its log; it is killed too if the caller is
         * cancelled while it waits.
         */
        suspend fun start(
            spec: ServiceSpec,
            timeout: Duration = START_TIMEOUT,
            logs: Path = LOG_DIRECTORY,
        ): ServiceProcess {
            val log = logs.createDirectories().resolve("${spec.name}-${spec.port}.log")
            val process =
                ProcessBuilder(spec.command(javaExecutable()))
                    .redirectErrorStream(true)
                    .redirectOutput(log.toFile())
                    .start()
            Runtime.getRuntime().addShutdownHook(Thread { process.destroyForcibly() })
            val service = ServiceProcess(spec, log, process)
            return service.killOnFailure {
                service
                    .awaitHealthy(TimeSource.Monotonic.markNow() + timeout, timeout)
                    .map { service }
                    .getOrElse { failure -> error(service.describe(failure)) }
            }
        }

        private fun javaExecutable(): String =
            ProcessHandle
                .current()
                .info()
                .command()
                .orElseThrow { IllegalStateException("The test JVM's java executable is unknown") }

        private fun healthRequest(service: URI): HttpRequest =
            HttpRequest
                .newBuilder(service.resolve("/actuator/health"))
                .timeout(HEALTH_REQUEST_TIMEOUT.toJavaDuration())
                .GET()
                .build()

        /** Runs [block]; if it throws, also when the caller is cancelled, kills the process before passing it on. */
        private inline fun <A> ServiceProcess.killOnFailure(block: () -> A): A =
            try {
                block()
            } catch (failure: Throwable) {
                kill()
                throw failure
            }
    }
}
