package org.voidchat.common.web

import kotlinx.serialization.json.Json
import org.springframework.boot.autoconfigure.AutoConfiguration
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean
import org.springframework.context.annotation.Bean
import org.voidchat.protocol.ProtocolJson

/**
 * Makes [ProtocolJson] the application's kotlinx `Json`, in place of the one Boot would build from
 * `spring.kotlinx.serialization.json.*`. Boot's codecs auto-configuration then registers the kotlinx JSON encoder
 * and decoder with it, so every `@Serializable` type a WebFlux handler reads or writes (the types of
 * shared/protocol) has the JSON the apps expect. Other types still go through Jackson.
 */
@AutoConfiguration(
    beforeName = ["org.springframework.boot.kotlinx.serialization.json.autoconfigure.KotlinxSerializationJsonAutoConfiguration"],
)
@ConditionalOnClass(Json::class)
class ProtocolJsonAutoConfiguration {
    /** The JSON format of everything clients see. */
    @Bean
    @ConditionalOnMissingBean
    fun protocolJson(): Json = ProtocolJson
}
