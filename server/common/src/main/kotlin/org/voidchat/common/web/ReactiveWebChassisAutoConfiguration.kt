package org.voidchat.common.web

import org.springframework.boot.autoconfigure.AutoConfiguration
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean
import org.springframework.boot.autoconfigure.condition.ConditionalOnWebApplication
import org.springframework.boot.webflux.error.ErrorWebExceptionHandler
import org.springframework.context.annotation.Bean

/**
 * The web half of the REST chassis for reactive services: request ids ([RequestIdWebFilter]) and every error as
 * `application/problem+json` ([ProblemExceptionHandler]). identity, the one servlet service, gets its own (VOID-103).
 */
@AutoConfiguration(beforeName = ["org.springframework.boot.webflux.autoconfigure.error.ErrorWebFluxAutoConfiguration"])
@ConditionalOnWebApplication(type = ConditionalOnWebApplication.Type.REACTIVE)
@ConditionalOnClass(name = ["org.springframework.boot.webflux.error.ErrorWebExceptionHandler"])
class ReactiveWebChassisAutoConfiguration {
    /** Gives every request an id. */
    @Bean
    @ConditionalOnMissingBean
    fun requestIdWebFilter(): RequestIdWebFilter = RequestIdWebFilter()

    /** Renders errors as problems. A service that declares its own [ErrorWebExceptionHandler] replaces it. */
    @Bean
    @ConditionalOnMissingBean(ErrorWebExceptionHandler::class)
    fun problemExceptionHandler(): ProblemExceptionHandler = ProblemExceptionHandler()
}
