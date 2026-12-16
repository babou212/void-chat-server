package org.voidchat.buildlogic

import org.gradle.api.Project
import org.gradle.api.attributes.Usage
import org.gradle.api.file.FileCollection
import org.gradle.kotlin.dsl.named
import org.springframework.boot.gradle.tasks.bundling.BootJar

/**
 * The Usage attribute value of a service's boot jar. voidchat.spring-service publishes the jar under it in the
 * consumable configuration `bootJarElements`, and [bootJarOf] asks for it. A module that runs services as processes
 * (server/e2e) so depends on their jars as artifacts, instead of reaching into another project's tasks, which the
 * configuration cache and project isolation forbid.
 */
const val BOOT_JAR_USAGE: String = "voidchat-boot-jar"

/**
 * Publishes this service's boot jar as an artifact of its own, in the consumable configuration `bootJarElements` under
 * [BOOT_JAR_USAGE], so a module that runs the service as a process (server/e2e) can depend on it through [bootJarOf]
 * without touching this project's tasks. Both service conventions (WebFlux and MVC) call it.
 */
fun Project.publishBootJar() {
    configurations.consumable("bootJarElements") {
        description = "The service's boot jar, for modules that run it as a process."
        attributes { attribute(Usage.USAGE_ATTRIBUTE, objects.named(BOOT_JAR_USAGE)) }
        outgoing.artifact(tasks.named<BootJar>("bootJar"))
    }
}

/**
 * The boot jar of the service project at [path], such as `:server:canary`, as a collection of one file. A task that
 * takes it as an input (as [PathSystemProperty] does) depends on the service's bootJar task, so the jar is built first.
 */
fun Project.bootJarOf(path: String): FileCollection {
    val suffix = path.split(':').filter(String::isNotEmpty).joinToString("") { it.replaceFirstChar(Char::uppercaseChar) }
    val service = dependencies.project(mapOf("path" to path))
    val declared = configurations.dependencyScope("bootJar$suffix") { dependencies.add(service) }
    return configurations
        .resolvable("bootJar${suffix}Path") {
            extendsFrom(declared.get())
            attributes { attribute(Usage.USAGE_ATTRIBUTE, objects.named(BOOT_JAR_USAGE)) }
        }.get()
}
