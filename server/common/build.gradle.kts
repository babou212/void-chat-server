import org.voidchat.buildlogic.PathSystemProperty

plugins {
    id("voidchat.spring-library")
    // The test application's request and response types are @Serializable, as shared/protocol's are.
    id("org.jetbrains.kotlin.plugin.serialization")
    `java-test-fixtures`
}

dependencies {
    // The chassis exposes suspend functions and flows to every service.
    api(libs.kotlinx.coroutines.core)
    api(libs.kotlinx.coroutines.reactor)
    // Events are protobuf messages.
    api(libs.protobuf.java)
    // Spring Boot binds Kotlin @ConfigurationProperties data classes (OutboxProperties, RedisRoleProperties) through
    // their constructors with kotlin-reflect.
    runtimeOnly(libs.kotlin.reflect)
    // Client-visible types (ProblemBody, Snowflake).
    api(project(":shared:protocol"))
    // Every service is an OAuth2 resource server (VOID-008).
    api(libs.spring.boot.starter.security.oauth2.resource.server)
    // Renders shared/protocol types with ProtocolJson.
    implementation(libs.spring.boot.kotlinx.serialization.json)
    // Metrics are part of every service's definition of done, and the outbox, consumer and idempotency
    // auto-configurations build Micrometer meters and observations, so the chassis brings Micrometer. A service must
    // also have actuator: with Micrometer present but not actuator's metrics module, Boot's WebFlux observation
    // auto-configuration fails at startup (MetricsProperties not found). voidchat.spring-service adds actuator.
    api(libs.micrometer.core)

    // Optional stacks. Each auto-configuration here is conditional on its classes, and a service brings the starters
    // it uses: a service without a database must not get R2DBC, whose auto-configuration fails without a URL.
    compileOnly(libs.spring.boot.starter.data.r2dbc)
    compileOnly(libs.r2dbc.postgresql)
    compileOnly(libs.spring.boot.starter.flyway)
    compileOnly(libs.spring.boot.starter.kafka)
    // The REST chassis is reactive; identity, the one servlet service, gets its own (VOID-103).
    compileOnly(libs.spring.boot.starter.webflux)
    compileOnly(libs.lettuce.core)

    // Test fixtures: the shared Postgres, Kafka and Redis containers and helpers around them.
    testFixturesApi(libs.testcontainers)
    testFixturesApi(libs.testcontainers.postgresql)
    testFixturesApi(libs.testcontainers.kafka)
    testFixturesApi(libs.kafka.clients)
    testFixturesImplementation(libs.postgresql)
    testFixturesCompileOnly(libs.spring.test)
    // TestIssuer signs real tokens; handler tests use spring-security-test's mockJwt().
    testFixturesImplementation(libs.spring.boot.starter.security.oauth2.resource.server)
    testFixturesApi(libs.spring.boot.starter.security.test)
    // DuplicateDeliveryTest, the template every consumer's test extends, is a JUnit test.
    testFixturesImplementation(libs.junit.jupiter)

    testImplementation(project(":shared:proto"))
    testImplementation(libs.spring.boot.starter.test)
    testImplementation(libs.reactor.test)
    testImplementation(libs.kotlinx.coroutines.test)
    testImplementation(libs.spring.boot.starter.data.r2dbc)
    testImplementation(libs.r2dbc.postgresql)
    testImplementation(libs.spring.boot.starter.flyway)
    testImplementation(libs.flyway.database.postgresql)
    testImplementation(libs.spring.boot.starter.kafka)
    testImplementation(libs.spring.boot.starter.webflux)
    testImplementation(libs.spring.boot.starter.webflux.test)
    // The REST chassis tests run a small service, with what services have: actuator (WebFlux's observation
    // auto-configuration needs the metrics module it brings) and Jackson's Kotlin module (it brings kotlin-reflect,
    // which Spring needs to call suspend handlers), plus bean validation for a request body.
    testImplementation(libs.spring.boot.starter.actuator)
    testImplementation(libs.jackson.module.kotlin)
    testImplementation(libs.spring.boot.starter.validation)
    testImplementation(libs.postgresql)
    testImplementation(libs.lettuce.core)
    testImplementation(libs.snakeyaml)
}

tasks.test {
    // ComposeTest reads deploy/compose.yaml and starts it.
    jvmArgumentProviders.add(PathSystemProperty("voidchat.deploy", files(layout.settingsDirectory.dir("deploy"))))
}
