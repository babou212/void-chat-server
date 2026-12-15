// Turns the protobuf events of shared/proto into the client JSON types of shared/protocol. Kept apart so the JSON
// types do not depend on the protobuf contracts.
plugins {
    id("voidchat.kotlin-library")
}

dependencies {
    api(project(":shared:protocol"))
    api(project(":shared:proto"))
}
