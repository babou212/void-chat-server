import org.voidchat.buildlogic.bootJarOf

plugins {
    id("voidchat.kotlin-library")
}

// Resolves the services' boot jars the way server/e2e resolves them, and prints what it got.
val appJar = bootJarOf(":server:app")
val mvcJar = bootJarOf(":server:mvc")

tasks.register("printAppJar") {
    val jar = appJar
    inputs.files(jar)
    doLast { println("Resolved: ${jar.files.map { it.name }}") }
}

tasks.register("printMvcJar") {
    val jar = mvcJar
    inputs.files(jar)
    doLast { println("Resolved: ${jar.files.map { it.name }}") }
}
