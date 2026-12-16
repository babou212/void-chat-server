package org.voidchat.common.web

import org.springframework.boot.autoconfigure.AutoConfiguration
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean
import org.springframework.boot.autoconfigure.condition.ConditionalOnWebApplication
import org.springframework.boot.webmvc.error.ErrorController
import org.springframework.context.annotation.Bean

/**
 * The web half of the REST chassis for servlet services (identity, VOID-103), the twin of
 * [ReactiveWebChassisAutoConfiguration]: request ids ([RequestIdFilter]) and every error as `application/problem+json`,
 * whether a handler throws it ([ProblemControllerAdvice]) or the servlet container reports it
 * ([ProblemErrorController]). The bodies and codes are the reactive ones: both stacks map errors with [problemOf].
 */
@AutoConfiguration(beforeName = ["org.springframework.boot.webmvc.autoconfigure.error.ErrorMvcAutoConfiguration"])
@ConditionalOnWebApplication(type = ConditionalOnWebApplication.Type.SERVLET)
@ConditionalOnClass(name = ["org.springframework.web.servlet.DispatcherServlet", "org.springframework.boot.webmvc.error.ErrorController"])
class ServletWebChassisAutoConfiguration {
    /** Gives every request an id. */
    @Bean
    @ConditionalOnMissingBean
    fun requestIdFilter(): RequestIdFilter = RequestIdFilter()

    /** Renders the exceptions handlers throw as problems. */
    @Bean
    @ConditionalOnMissingBean
    fun problemControllerAdvice(): ProblemControllerAdvice = ProblemControllerAdvice()

    /** Renders the errors the container reports as problems. A service that declares its own [ErrorController] replaces it. */
    @Bean
    @ConditionalOnMissingBean(ErrorController::class)
    fun problemErrorController(): ProblemErrorController = ProblemErrorController()
}
