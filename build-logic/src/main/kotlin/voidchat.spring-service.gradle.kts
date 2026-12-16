import org.voidchat.buildlogic.NoServletContainerCheck
import org.voidchat.buildlogic.catalog
import org.voidchat.buildlogic.lib
import org.voidchat.buildlogic.publishBootJar

plugins {
    id("voidchat.kotlin-library")
    id("org.jetbrains.kotlin.plugin.spring")
    id("org.springframework.boot")
}

dependencies {
    implementation(project(":server:common"))
    implementation(catalog.lib("spring-boot-starter-webflux"))
    implementation(catalog.lib("spring-boot-starter-actuator"))
    // Traces through Micrometer's OpenTelemetry bridge, exported over OTLP when switched on, and metrics on
    // /actuator/prometheus (VOID-011); server/common sets the defaults.
    implementation(catalog.lib("spring-boot-starter-opentelemetry"))
    runtimeOnly(catalog.lib("micrometer-registry-prometheus"))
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
publishBootJar()

// A WebFlux service runs on Netty. With a servlet container on the classpath Boot would start a servlet application
// instead, so the build refuses one (identity, the one servlet service, uses voidchat.spring-mvc-service).
val noServletContainer =
    tasks.register<NoServletContainerCheck>("noServletContainer") {
        description = "Fails if a servlet container (Tomcat, Jetty, Undertow) is on the runtime classpath."
        group = LifecycleBasePlugin.VERIFICATION_GROUP
        rootComponent = configurations.named("runtimeClasspath").flatMap { it.incoming.resolutionResult.rootComponent }
        report = layout.buildDirectory.file("reports/no-servlet-container.txt")
    }

tasks.named("check") {
    dependsOn(noServletContainer)
}
