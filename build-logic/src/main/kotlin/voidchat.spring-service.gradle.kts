import org.springframework.boot.gradle.tasks.bundling.BootJar
import org.voidchat.buildlogic.BOOT_JAR_USAGE
import org.voidchat.buildlogic.catalog
import org.voidchat.buildlogic.lib

plugins {
    id("voidchat.kotlin-library")
    id("org.jetbrains.kotlin.plugin.spring")
    id("org.springframework.boot")
}

dependencies {
    implementation(project(":server:common"))
    implementation(catalog.lib("spring-boot-starter-webflux"))
    implementation(catalog.lib("spring-boot-starter-actuator"))
    implementation(catalog.lib("kotlinx-coroutines-core"))
    implementation(catalog.lib("kotlinx-coroutines-reactor"))
    implementation(catalog.lib("reactor-kotlin-extensions"))
    implementation(catalog.lib("jackson-module-kotlin"))

    testImplementation(testFixtures(project(":server:common")))
    testImplementation(catalog.lib("spring-boot-starter-test"))
    testImplementation(catalog.lib("spring-boot-starter-webflux-test"))
    testImplementation(catalog.lib("kotlinx-coroutines-test"))
}

// The boot jar as an artifact of its own, so a module that runs the service as a process (server/e2e) can depend on it
// through bootJarOf, without touching this project's tasks.
configurations.consumable("bootJarElements") {
    description = "The service's boot jar, for modules that run it as a process."
    attributes { attribute(Usage.USAGE_ATTRIBUTE, objects.named(BOOT_JAR_USAGE)) }
    outgoing.artifact(tasks.named<BootJar>("bootJar"))
}
