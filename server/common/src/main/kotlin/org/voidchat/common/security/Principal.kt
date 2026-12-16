package org.voidchat.common.security

import arrow.core.Either
import arrow.core.getOrElse
import arrow.core.left
import arrow.core.raise.Raise
import arrow.core.raise.either
import arrow.core.right
import kotlinx.coroutines.reactor.awaitSingleOrNull
import org.springframework.http.HttpStatus
import org.springframework.security.core.context.ReactiveSecurityContextHolder
import org.springframework.security.oauth2.jwt.Jwt
import org.springframework.security.oauth2.jwt.JwtClaimNames
import org.voidchat.common.web.CommonErrorCodes
import org.voidchat.common.web.ProblemException
import org.voidchat.common.web.problem
import org.voidchat.protocol.Snowflake

/**
 * Who is calling, as read from a verified access token: the user (a person or a bot), the login session the token
 * belongs to, its scopes, and whether the user's email is verified, the session passed MFA and the user is a bot.
 */
data class Principal(
    val userId: Snowflake,
    val loginSession: String?,
    val scopes: Set<String>,
    val verified: Boolean,
    val mfa: Boolean,
    val bot: Boolean,
)

/** Why a token's claims do not make a [Principal]. */
sealed interface PrincipalError {
    /** The claim at fault. */
    val claim: String

    /** The subject is missing or is not a user id: a positive decimal number, written without sign or leading zeros. */
    data class InvalidSubject(
        val subject: String?,
    ) : PrincipalError {
        override val claim: String = JwtClaimNames.SUB
    }

    /** [claim] is present but has the wrong type. */
    data class MalformedClaim(
        override val claim: String,
    ) : PrincipalError
}

/** The 401 `invalid_token` problem a request whose token has [this] malformed claim is refused with. Pure. */
fun PrincipalError.toProblem(): ProblemException =
    problem(HttpStatus.UNAUTHORIZED, CommonErrorCodes.INVALID_TOKEN, "The access token's $claim claim is malformed.")

/** The names of the claims identity puts in access tokens (VOID-019, VOID-090) beyond the registered ones. */
object VoidChatClaims {
    const val LOGIN_SESSION = "login_session"
    const val SCOPE = "scope"
    const val EMAIL_VERIFIED = "email_verified"
    const val MFA = "mfa"
    const val BOT = "bot"
    const val ROLES = "roles"
}

/** The user id in a token's [subject], which must be a positive decimal number in its canonical form. */
fun parseUserId(subject: String?): Either<PrincipalError.InvalidSubject, Snowflake> =
    subject
        ?.toLongOrNull()
        ?.takeIf { it > 0 && it.toString() == subject }
        ?.let { Snowflake(it).right() }
        ?: PrincipalError.InvalidSubject(subject).left()

/**
 * The [Principal] of a verified token. Pure. The subject must be a user id; `scope` is a space-separated string
 * or a list; `login_session` is a string; `email_verified`, `mfa` and `bot` are booleans, false when missing.
 */
fun Jwt.toPrincipal(): Either<PrincipalError, Principal> = principalOf(claims)

/** The [Principal] of a token with these [claims], as [toPrincipal] reads them. */
fun principalOf(claims: Map<String, Any?>): Either<PrincipalError, Principal> =
    either {
        Principal(
            userId = parseUserId(claims[JwtClaimNames.SUB]?.toString()).bind(),
            loginSession = optionalString(claims, VoidChatClaims.LOGIN_SESSION),
            scopes = scopes(claims[VoidChatClaims.SCOPE]),
            verified = flag(claims, VoidChatClaims.EMAIL_VERIFIED),
            mfa = flag(claims, VoidChatClaims.MFA),
            bot = flag(claims, VoidChatClaims.BOT),
        )
    }

/**
 * The [Principal] of the current request, for handlers on routes that need a token. Calling it on a request that
 * was not authenticated with a bearer token is a bug and throws [IllegalStateException]. A token whose claims are
 * malformed (only possible when the issuer has a bug) is refused as 401 `invalid_token`.
 */
suspend fun currentPrincipal(): Principal {
    val authentication = ReactiveSecurityContextHolder.getContext().awaitSingleOrNull()?.authentication
    val jwt = checkNotNull(authentication?.principal as? Jwt) { "currentPrincipal() needs a request authenticated with a bearer token" }
    return jwt.toPrincipal().getOrElse { throw it.toProblem() }
}

private fun Raise<PrincipalError>.optionalString(
    claims: Map<String, Any?>,
    name: String,
): String? =
    when (val value = claims[name]) {
        null -> null
        is String -> value
        else -> raise(PrincipalError.MalformedClaim(name))
    }

private fun Raise<PrincipalError>.flag(
    claims: Map<String, Any?>,
    name: String,
): Boolean =
    when (val value = claims[name]) {
        null -> false
        is Boolean -> value
        else -> raise(PrincipalError.MalformedClaim(name))
    }

private fun Raise<PrincipalError>.scopes(value: Any?): Set<String> =
    when (value) {
        null -> emptySet()
        is String -> value.split(' ').filter { it.isNotEmpty() }.toSet()
        is Collection<*> -> value.map { it as? String ?: raise(PrincipalError.MalformedClaim(VoidChatClaims.SCOPE)) }.toSet()
        else -> raise(PrincipalError.MalformedClaim(VoidChatClaims.SCOPE))
    }
