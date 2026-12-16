// fanout: reads events, renders each to client JSON once, and writes it to the inbox partitions of the gateway nodes
// with a session in its audience. No REST API (health and metrics only) and no database.
plugins {
    id("voidchat.spring-service")
}

dependencies {
    // The events it reads and the inbox records it writes (shared/proto), and their client JSON (shared/protocol).
    implementation(project(":shared:protocol-mappers"))
    implementation(libs.spring.boot.starter.kafka)
    // The routing registry is on the state Redis (server/common's RedisAutoConfiguration).
    implementation(libs.lettuce.core)
}
