import org.voidchat.buildlogic.catalog
import org.voidchat.buildlogic.lib
import org.voidchat.buildlogic.publishBootJar

// A service on Spring MVC and JDBC instead of WebFlux. Only identity: Spring Security's authorization server, MFA
// rules, passkeys and JDBC one-time tokens exist for the servlet stack alone (VOID-103). server/common's servlet
// chassis gives it the security rules, problem details and request ids of every other service, and turns on virtual
// threads, so a request waiting on the database holds no platform thread.
plugins {
    id("voidchat.kotlin-library")
    id("org.jetbrains.kotlin.plugin.spring")
    id("org.springframework.boot")
}

dependencies {
    implementation(project(":server:common"))
    implementation(catalog.lib("spring-boot-starter-webmvc"))
    // Common brings Micrometer, and without actuator's metrics module Boot's observation auto-configuration fails at
    // startup (MetricsProperties not found).
    implementation(catalog.lib("spring-boot-starter-actuator"))
    // Traces and metrics as in every other service (VOID-011).
    implementation(catalog.lib("spring-boot-starter-opentelemetry"))
    runtimeOnly(catalog.lib("micrometer-registry-prometheus"))
    implementation(catalog.lib("spring-boot-starter-jdbc"))
    implementation(catalog.lib("jackson-module-kotlin"))

    testImplementation(testFixtures(project(":server:common")))
    testImplementation(catalog.lib("spring-boot-starter-test"))
}

// The boot jar as an artifact of its own, as voidchat.spring-service publishes it, for server/e2e.
publishBootJar()
