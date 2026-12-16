package org.voidchat.gateway.connection

import arrow.core.Either
import arrow.core.raise.either
import arrow.core.raise.ensure
import kotlinx.coroutines.reactor.awaitSingle
import org.springframework.security.oauth2.jwt.BadJwtException
import org.springframework.security.oauth2.jwt.Jwt
import org.springframework.security.oauth2.jwt.ReactiveJwtDecoder
import org.voidchat.common.security.API_SCOPE
import org.voidchat.common.security.Principal
import org.voidchat.common.security.PrincipalError
import org.voidchat.common.security.toPrincipal

/** Why the token in IDENTIFY or RESUME was not accepted. Each closes the socket with 4004. */
sealed interface AuthenticationFailure {
    /** The decoder refused it: signature, issuer, audience, lifetime or subject. */
    data class Rejected(
        val reason: String,
    ) : AuthenticationFailure

    /** Its claims do not make a principal. */
    data class Malformed(
        val error: PrincipalError,
    ) : AuthenticationFailure

    /** It lacks the scope `api`. */
    data object MissingScope : AuthenticationFailure
}

/**
 * Checks the access token a client sends in IDENTIFY or RESUME, the same one the REST API takes: Boot's
 * [ReactiveJwtDecoder] verifies it (signature, issuer, audience `voidchat-api`, lifetime, a user id as subject), and
 * it must carry the scope `api`.
 *
 * Only a [BadJwtException] means the token is bad. Anything else the decoder throws, such as when identity's key set
 * cannot be fetched, is an outage: [authenticate] throws it, and the caller closes the socket with 4000 rather than
 * tell the client its token is bad.
 */
class Authenticator(
    private val decoder: ReactiveJwtDecoder,
) {
    suspend fun authenticate(token: String): Either<AuthenticationFailure, Principal> =
        either {
            val jwt =
                Either
                    .catchOrThrow<BadJwtException, Jwt> { decoder.decode(token).awaitSingle() }
                    .mapLeft { failure -> AuthenticationFailure.Rejected(failure.javaClass.simpleName) }
                    .bind()
            val principal = jwt.toPrincipal().mapLeft(AuthenticationFailure::Malformed).bind()
            withApiScope(principal).bind()
        }
}

/** [principal] if its token grants the scope `api`. */
fun withApiScope(principal: Principal): Either<AuthenticationFailure, Principal> =
    either {
        ensure(API_SCOPE in principal.scopes) { AuthenticationFailure.MissingScope }
        principal
    }
