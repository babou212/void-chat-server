package org.voidchat.common.security

import org.springframework.boot.autoconfigure.AutoConfiguration
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass
import org.springframework.context.annotation.Bean
import org.springframework.security.oauth2.core.OAuth2TokenValidator
import org.springframework.security.oauth2.jwt.Jwt

/**
 * Adds [userIdSubjectValidator] to the token checks of every service, reactive or not: Boot's resource-server
 * auto-configuration adds every `OAuth2TokenValidator<Jwt>` bean to the decoder it builds from
 * `spring.security.oauth2.resourceserver.jwt.*`, next to the issuer, audience and timestamp checks. The audience
 * check is on even when a service does not set `audiences`: [DefaultAudienceEnvironmentPostProcessor] defaults it to
 * [API_AUDIENCE].
 */
@AutoConfiguration
@ConditionalOnClass(Jwt::class)
class TokenValidationAutoConfiguration {
    /** The subject of every accepted token is a user id. */
    @Bean
    fun subjectIsUserIdValidator(): OAuth2TokenValidator<Jwt> = userIdSubjectValidator()
}
