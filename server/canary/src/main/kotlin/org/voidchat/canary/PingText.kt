package org.voidchat.canary

import arrow.core.Either
import arrow.core.raise.either
import arrow.core.raise.ensure

/** The most a ping's text may have, in Unicode code points: an emoji counts as one, not as its two UTF-16 units. */
const val MAX_PING_TEXT_LENGTH = 200

/**
 * The text of a ping as [validatePingText] accepts it: trimmed, 1 to [MAX_PING_TEXT_LENGTH] code points, and no
 * control character other than a newline.
 */
@JvmInline
value class PingText internal constructor(
    val value: String,
)

/** Why a ping's text is refused. */
sealed interface InvalidPingText {
    /** Nothing is left once the text is trimmed. */
    data object Empty : InvalidPingText

    /** The trimmed text has [length] code points, more than [MAX_PING_TEXT_LENGTH]. */
    data class TooLong(
        val length: Int,
    ) : InvalidPingText

    /** The text has the control character [codePoint]; a newline is the only one allowed. */
    data class ControlCharacter(
        val codePoint: Int,
    ) : InvalidPingText
}

/**
 * [raw] as a ping's text: trimmed of surrounding whitespace, then 1 to [MAX_PING_TEXT_LENGTH] code points with no
 * control character but a newline (so no tab, carriage return or NUL). Pure.
 */
fun validatePingText(raw: String): Either<InvalidPingText, PingText> =
    either {
        val text = raw.trim()
        val length = text.codePointCount(0, text.length)
        ensure(length > 0) { InvalidPingText.Empty }
        ensure(length <= MAX_PING_TEXT_LENGTH) { InvalidPingText.TooLong(length) }
        text
            .codePoints()
            .toArray()
            .firstOrNull(::isForbiddenControl)
            ?.let { raise(InvalidPingText.ControlCharacter(it)) }
        PingText(text)
    }

/** A control character (Unicode category Cc) other than a newline. */
private fun isForbiddenControl(codePoint: Int): Boolean = codePoint != '\n'.code && Character.isISOControl(codePoint)
