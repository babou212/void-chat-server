// The canary: a tiny service that takes a ping over REST and publishes it through the outbox, so the delivery path
// is proven before any real feature exists, and later measured in every environment.
plugins {
    id("voidchat.spring-service")
}

dependencies {
    // Pinged.toDto(): the reply renders the ping as the event does.
    implementation(project(":shared:protocol-mappers"))

    // The pings table and the outbox, through R2DBC; Flyway migrates over JDBC.
    implementation(libs.spring.boot.starter.data.r2dbc)
    runtimeOnly(libs.r2dbc.postgresql)
    implementation(libs.spring.boot.starter.flyway)
    runtimeOnly(libs.flyway.database.postgresql)
    runtimeOnly(libs.postgresql)

    // The outbox relay publishes with Kafka; the topic is declared as a NewTopic bean.
    implementation(libs.spring.boot.starter.kafka)

    // The state Redis, where the id generator leases its worker number.
    runtimeOnly(libs.lettuce.core)
}
