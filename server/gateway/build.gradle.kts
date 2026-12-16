// The WebSocket gateway: holds client sessions in memory, reads its own partition of gateway.inbox and delivers each
// record to the local sessions it is for. It has no database and no REST API.
plugins {
    id("voidchat.spring-service")
    `java-test-fixtures`
}

dependencies {
    // InboxRecord, the value type of gateway.inbox.
    implementation(project(":shared:proto"))
    // KafkaAdmin declares gateway.inbox; the inbox reader is a plain KafkaConsumer built from Boot's settings.
    implementation(libs.spring.boot.starter.kafka)
    // The routing registry and the slot lease, on the state Redis.
    implementation(libs.lettuce.core)
    // Session state (replay buffers, recent event ids, the node's maps) as persistent collections.
    implementation(libs.kotlinx.collections.immutable)

    // TestGatewayClient speaks the client protocol and reads frames with ProtocolJson.
    testFixturesApi(project(":shared:protocol"))
    testFixturesImplementation(libs.kotlinx.coroutines.core)
}
