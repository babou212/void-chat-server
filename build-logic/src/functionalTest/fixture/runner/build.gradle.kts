import org.voidchat.buildlogic.bootJarOf

plugins {
    id("voidchat.kotlin-library")
}

// Resolves server/app's boot jar the way server/e2e resolves the services' jars, and prints what it got.
val appJar = bootJarOf(":server:app")

tasks.register("printAppJar") {
    val jar = appJar
    inputs.files(jar)
    doLast { println("Resolved: ${jar.files.map { it.name }}") }
}
