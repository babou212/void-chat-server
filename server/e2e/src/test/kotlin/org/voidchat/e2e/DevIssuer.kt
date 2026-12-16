package org.voidchat.e2e

import arrow.core.Either
import arrow.core.getOrElse
import arrow.core.raise.either
import arrow.core.raise.ensureNotNull
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.runBlocking
import org.voidchat.common.testing.TestIssuer
import java.time.Duration

/** identity's port (docs/reference.md). */
const val IDENTITY_PORT = 8110

/**
 * The issuer name every service's application.yaml expects (`issuer-uri`), with the key set at its
 * `/oauth2/jwks`. A [TestIssuer] names itself by the address it is bound to (127.0.0.1), so the dev tokens carry this
 * name instead.
 */
const val IDENTITY_ISSUER = "http://localhost:$IDENTITY_PORT"

/** How long the printed tokens last: long enough for an afternoon of trying things by hand. */
val DEV_TOKEN_LIFETIME: Duration = Duration.ofHours(12)

/** A command-line argument that is not a user id. */
data class NotAUserId(
    val argument: String,
)

/** The user ids in [args], positive whole numbers; user 1 when there are none. */
fun userIdsOf(args: List<String>): Either<NotAUserId, List<Long>> =
    either {
        args.ifEmpty { listOf("1") }.map { argument -> ensureNotNull(argument.toLongOrNull()?.takeIf { it > 0 }) { NotAUserId(argument) } }
    }

/** A token for [userId] from [IDENTITY_ISSUER] that lasts [DEV_TOKEN_LIFETIME] instead of the usual 15 minutes. */
fun TestIssuer.devToken(userId: Long): String {
    val claims = claims(userId)
    return sign(claims.copy(issuer = IDENTITY_ISSUER, expiresAt = claims.issuedAt + DEV_TOKEN_LIFETIME))
}

/**
 * A token issuer for running the spine by hand until identity exists (VOID-018): `./gradlew :server:e2e:devIssuer`.
 * It serves a [TestIssuer]'s key set on identity's port, prints a token for each user id given (`--args='1 2'`; user
 * 1 when none is), and serves until interrupted. Its key is new on every start under the same key id, and services
 * keep the key they fetched, so restart the services after restarting it.
 */
fun main(args: Array<String>) {
    val userIds = userIdsOf(args.toList()).getOrElse { error("Not a user id: '${it.argument}'. Pass user ids, such as --args='1 2'") }
    val issuer = TestIssuer.start(port = IDENTITY_PORT)
    println("Dev issuer $IDENTITY_ISSUER is serving its key set at $IDENTITY_ISSUER${TestIssuer.JWK_SET_PATH}. Stop it with Ctrl-C.")
    userIds.forEach { userId ->
        println("\nToken for user $userId, valid for ${DEV_TOKEN_LIFETIME.toHours()} hours:\n${issuer.devToken(userId)}")
    }
    runBlocking { awaitCancellation() }
}
