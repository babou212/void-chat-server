// The JSON types clients see, the id layout and the gateway frame codec, for the server only. The apps share no code
// with the server: they generate their own types from the API reference (VOID-097).
plugins {
    id("voidchat.kotlin-library")
    id("org.jetbrains.kotlin.plugin.serialization")
}

dependencies {
    // Part of the public API (Json, serializers), so consumers compile against it too.
    api(libs.kotlinx.serialization.json)
}
