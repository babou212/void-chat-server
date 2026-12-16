// A sample of the servlet chassis (VOID-103): a service on Spring MVC and JDBC, as identity will be, with nothing of
// identity in it. It serves the REST chassis contract's routes, appends to the outbox over JDBC and runs the unchanged
// outbox relay over a small R2DBC pool of its own, next to Hikari.
plugins {
    id("voidchat.spring-mvc-service")
    // The routes' request and response types are @Serializable, as shared/protocol's are.
    id("org.jetbrains.kotlin.plugin.serialization")
}

dependencies {
    // Bean validation of request bodies and parameters.
    implementation(libs.spring.boot.starter.validation)

    // The database over JDBC (Hikari), migrated by Flyway: the outbox table is common's migration.
    runtimeOnly(libs.postgresql)
    implementation(libs.spring.boot.starter.flyway)
    runtimeOnly(libs.flyway.database.postgresql)

    // The outbox relay reads the outbox over R2DBC, with a small pool of its own, and publishes with Kafka.
    implementation(libs.spring.boot.starter.data.r2dbc)
    runtimeOnly(libs.r2dbc.postgresql)
    implementation(libs.spring.boot.starter.kafka)

    // gRPC on a Netty server of its own, on the REST port + 1000 (VOID-009, VOID-103): the sample serves the probe
    // service from shared/proto's test fixtures.
    implementation(libs.spring.boot.starter.grpc.server)
    implementation(testFixtures(project(":shared:proto")))

    // The outbox tests LISTEN for the outbox's notification with the Postgres driver itself.
    testImplementation(libs.postgresql)
    // A servlet service that calls others over gRPC is an OAuth2 client of identity; its security chains must not change.
    testImplementation(libs.spring.boot.starter.security.oauth2.client)
}
