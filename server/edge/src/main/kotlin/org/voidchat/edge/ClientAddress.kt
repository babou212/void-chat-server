package org.voidchat.edge

import arrow.core.Either
import arrow.core.EitherNel
import arrow.core.mapOrAccumulate
import arrow.core.raise.either
import arrow.core.raise.ensure
import arrow.core.raise.ensureNotNull
import org.springframework.web.server.ServerWebExchange
import java.math.BigInteger
import java.net.InetAddress

/** The header proxies list the addresses a request came through in, the client's first. */
const val X_FORWARDED_FOR: String = "X-Forwarded-For"

/** A range of addresses: those whose first [prefixLength] bits are [network]'s. */
data class Cidr(
    val network: InetAddress,
    val prefixLength: Int,
) {
    /** True when [address] is in this range. An IPv4 address is never in an IPv6 range, nor the reverse. */
    fun contains(address: InetAddress): Boolean {
        val bits = network.address.size * Byte.SIZE_BITS
        return address.address.size == network.address.size &&
            prefix(address.address, bits) == prefix(network.address, bits)
    }

    private fun prefix(
        bytes: ByteArray,
        bits: Int,
    ): BigInteger = BigInteger(1, bytes).shiftRight(bits - prefixLength)
}

/** The proxies whose `X-Forwarded-For` edge believes. */
data class TrustedProxies(
    val networks: List<Cidr>,
) {
    /** True when [address] is one of the trusted proxies. */
    fun trusts(address: InetAddress): Boolean = networks.any { it.contains(address) }

    companion object {
        /** No proxy is trusted: the client is always the connection's remote address. */
        val NONE: TrustedProxies = TrustedProxies(emptyList())
    }
}

/**
 * [text] as an IP address when it is an IPv4 or IPv6 literal, optionally in brackets, otherwise null. Pure: a host
 * name is not looked up. An IPv4-mapped IPv6 address is the IPv4 address it maps.
 */
fun parseAddress(text: String): InetAddress? =
    text
        .trim()
        .removeSurrounding("[", "]")
        .takeIf { it.isNotEmpty() }
        ?.let { literal -> Either.catchOrThrow<IllegalArgumentException, InetAddress> { InetAddress.ofLiteral(literal) }.getOrNull() }

/** Why a value of `voidchat.edge.trusted-proxies` is not an address or range. */
sealed interface CidrProblem {
    /** What the value is, for the startup failure. */
    fun describe(): String

    /** [text] does not start with an IP address. */
    data class NotAnAddress(
        val text: String,
    ) : CidrProblem {
        override fun describe() = "'$text' is not an IP address or CIDR range"
    }

    /** [text] has a slash without a prefix length after it. */
    data class NoPrefixLength(
        val text: String,
    ) : CidrProblem {
        override fun describe() = "'$text' has no prefix length after the slash"
    }

    /** [text]'s prefix length is more than its address's [bits], or negative. */
    data class PrefixOutOfRange(
        val text: String,
        val bits: Int,
    ) : CidrProblem {
        override fun describe() = "'$text' has a prefix length outside 0..$bits"
    }
}

/**
 * [text], an address or a CIDR range such as `10.0.0.0/8` or `2001:db8::/32`, as a [Cidr]; a bare address is a range
 * of one. Pure.
 */
fun parseCidr(text: String): Either<CidrProblem, Cidr> =
    either {
        val address = text.substringBefore('/')
        val network = ensureNotNull(parseAddress(address)) { CidrProblem.NotAnAddress(text) }
        val bits = network.address.size * Byte.SIZE_BITS
        val prefixLength =
            if ('/' in text) {
                ensureNotNull(text.substringAfter('/').toIntOrNull()) { CidrProblem.NoPrefixLength(text) }
            } else {
                bits
            }
        ensure(prefixLength in 0..bits) { CidrProblem.PrefixOutOfRange(text, bits) }
        Cidr(network, prefixLength)
    }

/** [values], `voidchat.edge.trusted-proxies`, as [TrustedProxies], or the problem of every value that is not an address or range. */
fun parseTrustedProxies(values: List<String>): EitherNel<CidrProblem, TrustedProxies> =
    values.mapOrAccumulate { parseCidr(it).bind() }.map(::TrustedProxies)

/**
 * The address of the client a request came from. Pure. It is [remote], the connection's address, unless that is a
 * trusted proxy; then edge walks the `X-Forwarded-For` entries ([forwardedFor], every value of the header in order)
 * from the right, past each trusted proxy, and the client is the first address that is not one. The walk stops at an
 * entry that is not an address, keeping the last address it reached: nothing to its left can be believed.
 */
fun clientAddress(
    remote: InetAddress,
    forwardedFor: List<String>,
    trusted: TrustedProxies,
): InetAddress = walk(remote, forwardedFor.flatMap { it.split(',') }.asReversed(), trusted)

private tailrec fun walk(
    current: InetAddress,
    leftward: List<String>,
    trusted: TrustedProxies,
): InetAddress {
    val next = leftward.firstOrNull()?.let(::parseAddress)
    return when {
        !trusted.trusts(current) || next == null -> current
        else -> walk(next, leftward.drop(1), trusted)
    }
}

/** The client address of this request, as [clientAddress] finds it. */
fun ServerWebExchange.clientAddress(trusted: TrustedProxies): InetAddress =
    clientAddress(request.remoteAddress?.address ?: UNKNOWN_ADDRESS, request.headers.getOrEmpty(X_FORWARDED_FOR), trusted)

/** Stands for a connection without a remote address, which Netty always gives. */
private val UNKNOWN_ADDRESS: InetAddress = InetAddress.ofLiteral("0.0.0.0")
