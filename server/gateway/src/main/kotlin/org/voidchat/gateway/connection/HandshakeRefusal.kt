package org.voidchat.gateway.connection

import arrow.core.Either
import arrow.core.raise.either
import arrow.core.raise.ensure
import org.springframework.http.HttpHeaders
import org.springframework.http.HttpStatus

/** Why a WebSocket handshake is refused before the upgrade. */
sealed interface HandshakeRefusal {
    /** The status the refusal is answered with. */
    val status: HttpStatus

    /** The request has an Origin header. Only browsers send one, and there is no web app. */
    data object BrowserOrigin : HandshakeRefusal {
        override val status: HttpStatus = HttpStatus.FORBIDDEN
    }
}

/** Whether a handshake with these [headers] may go ahead. */
fun checkHandshake(headers: HttpHeaders): Either<HandshakeRefusal, Unit> =
    either {
        ensure(!headers.containsHeader(HttpHeaders.ORIGIN)) { HandshakeRefusal.BrowserOrigin }
    }
