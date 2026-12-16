package org.voidchat.common.security

import arrow.core.getOrElse
import org.springframework.security.core.context.SecurityContextHolder
import org.springframework.security.oauth2.jwt.Jwt

/**
 * The [Principal] of the current request, for servlet handlers on routes that need a token: the blocking twin of
 * [currentPrincipal], read from Spring Security's context of the request's thread. Calling it on a request that was
 * not authenticated with a bearer token is a bug and throws [IllegalStateException]. A token whose claims are
 * malformed (only possible when the issuer has a bug) is refused as 401 `invalid_token` ([toProblem]).
 */
fun servletPrincipal(): Principal {
    val jwt =
        checkNotNull(SecurityContextHolder.getContext().authentication?.principal as? Jwt) {
            "servletPrincipal() needs a request authenticated with a bearer token"
        }
    return jwt.toPrincipal().getOrElse { throw it.toProblem() }
}
