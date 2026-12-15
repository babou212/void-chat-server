package org.voidchat.protocol

import kotlinx.serialization.ExperimentalSerializationApi
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonNamingStrategy

/**
 * The JSON format of everything clients see, over REST and the gateway alike: snake_case names, unknown keys
 * ignored so an older app reads a newer payload, ids as strings (see [Snowflake]) and `kotlin.time.Instant` as
 * ISO-8601 text. Properties left at their default value are not written.
 */
@OptIn(ExperimentalSerializationApi::class)
val ProtocolJson: Json =
    Json {
        namingStrategy = JsonNamingStrategy.SnakeCase
        ignoreUnknownKeys = true
    }
