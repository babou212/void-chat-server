package org.voidchat.gateway.session

/** A session's id, which READY gives the client and RESUME sends back: 32 lower-case hex digits. */
@JvmInline
value class SessionId(
    val value: String,
) {
    override fun toString(): String = value
}

/** How many random bytes make a [SessionId]. */
const val SESSION_ID_BYTES: Int = 16

/** The id made of [bytes], each written as two lower-case hex digits. Bytes of another length are a bug in the caller. */
fun sessionIdOf(bytes: ByteArray): SessionId {
    require(bytes.size == SESSION_ID_BYTES) { "A session id is made of $SESSION_ID_BYTES bytes, got ${bytes.size}" }
    return SessionId(bytes.joinToString("") { byte -> (byte.toInt() and BYTE_MASK).toString(HEX).padStart(2, '0') })
}

private const val BYTE_MASK = 0xFF
private const val HEX = 16
