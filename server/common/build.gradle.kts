import org.voidchat.buildlogic.PathSystemProperty

plugins {
    id("voidchat.kotlin-library")
    `java-test-fixtures`
}

dependencies {
    // The chassis exposes suspend functions and flows to every service.
    api(libs.kotlinx.coroutines.core)

    // Test fixtures: the shared Postgres, Kafka and Redis containers and helpers around them.
    testFixturesApi(libs.testcontainers)
    testFixturesApi(libs.testcontainers.postgresql)
    testFixturesApi(libs.testcontainers.kafka)
    testFixturesApi(libs.kafka.clients)
    testFixturesImplementation(libs.postgresql)
    testFixturesCompileOnly(libs.spring.test)

    testImplementation(libs.postgresql)
    testImplementation(libs.lettuce.core)
    testImplementation(libs.snakeyaml)
}

tasks.test {
    // ComposeTest reads deploy/compose.yaml and starts it.
    jvmArgumentProviders.add(PathSystemProperty("voidchat.deploy", files(layout.settingsDirectory.dir("deploy"))))
}
