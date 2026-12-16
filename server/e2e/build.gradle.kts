import org.voidchat.buildlogic.PathSystemProperty
import org.voidchat.buildlogic.bootJarOf

// End-to-end tests: the services' boot jars run as separate processes against the test infrastructure, and the tests
// talk to them as the apps do, over REST and the gateway WebSocket. Tests only; there is no main code.
plugins {
    id("voidchat.kotlin-library")
}

dependencies {
    // TestInfra, TestIssuer, KafkaProbe and eventually; TestGatewayClient and the client protocol.
    testImplementation(testFixtures(project(":server:common")))
    testImplementation(testFixtures(project(":server:gateway")))
    // Canary events sent straight to Kafka, for the duplicate-delivery case.
    testImplementation(project(":shared:proto"))
    testImplementation(libs.kotlinx.coroutines.core)
    // Reads the routing registry directly.
    testImplementation(libs.lettuce.core)
    // The OTLP receiver that collects the services' spans decodes OpenTelemetry's protobuf messages.
    testImplementation(libs.opentelemetry.proto)
}

// The services under test, built by their own projects and resolved as artifacts.
val serviceJars = listOf("canary", "fanout", "gateway").associateWith { service -> bootJarOf(":server:$service") }

tasks.test {
    // One property per service, read by serviceJar(): the jar is an input, so a changed service reruns the tests.
    serviceJars.forEach { (service, jar) -> jvmArgumentProviders.add(PathSystemProperty("voidchat.e2e.$service-jar", jar)) }
}

// Until identity exists (VOID-018), a token issuer at its address, for running the spine by hand.
tasks.register<JavaExec>("devIssuer") {
    description = "Serves a development token issuer on identity's port (8110) and prints tokens (--args='<user id>...')."
    group = "application"
    classpath = sourceSets.test.get().runtimeClasspath
    mainClass = "org.voidchat.e2e.DevIssuerKt"
}
