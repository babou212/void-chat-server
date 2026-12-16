package org.voidchat.canary

/**
 * The codes of the canary's own errors, in the `code` of a problem body; the chassis's are in `CommonErrorCodes`.
 * Codes are part of the API: once released they never change.
 */
object CanaryErrorCodes {
    /** 400: the ping's text is empty once trimmed, too long, or has a control character other than a newline. */
    const val INVALID_TEXT = "invalid_text"

    /** Every code above, for the error catalog. */
    val ALL: List<String> = listOf(INVALID_TEXT)
}
