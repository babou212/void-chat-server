package org.voidchat.common.testing

/**
 * Image tags of the local infrastructure, used by [TestInfra]. deploy/compose.yaml must use the same tags;
 * ComposeTest fails the build when the two differ.
 */
object Images {
    const val POSTGRES = "postgres:18"
    const val KAFKA = "apache/kafka-native:4.4.0"
    const val REDIS = "redis:8"

    /** Compose service name to image. */
    val byComposeService: Map<String, String> =
        mapOf(
            "postgres" to POSTGRES,
            "kafka" to KAFKA,
            "redis" to REDIS,
        )
}
