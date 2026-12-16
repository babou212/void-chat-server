package org.voidchat.edge

import arrow.core.getOrElse
import arrow.core.left
import arrow.core.nonEmptyListOf
import arrow.core.right
import java.net.InetAddress
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class ClientAddressTest {
    private fun address(text: String): InetAddress = checkNotNull(parseAddress(text)) { "Not an address: $text" }

    private fun trusting(vararg ranges: String): TrustedProxies =
        parseTrustedProxies(ranges.toList()).getOrElse { error("Bad ranges: $it") }

    private val proxies = trusting("10.0.0.0/8", "192.0.2.1", "2001:db8::/32")

    @Test
    fun `an untrusted remote address is the client, whatever X-Forwarded-For says`() {
        val remote = address("198.51.100.20")

        assertEquals(remote, clientAddress(remote, listOf("203.0.113.9"), proxies))
        assertEquals(remote, clientAddress(remote, emptyList(), TrustedProxies.NONE))
        assertEquals(remote, clientAddress(remote, listOf("203.0.113.9"), TrustedProxies.NONE))
    }

    @Test
    fun `behind a chain of trusted proxies the client is the rightmost untrusted entry`() {
        val forwardedFor = listOf("203.0.113.9, 198.51.100.7", "192.0.2.1 , 10.1.2.3")

        assertEquals(address("198.51.100.7"), clientAddress(address("10.0.0.1"), forwardedFor, proxies))
    }

    @Test
    fun `a trusted remote without X-Forwarded-For is the client`() {
        assertEquals(address("10.0.0.1"), clientAddress(address("10.0.0.1"), emptyList(), proxies))
    }

    @Test
    fun `when every entry is a trusted proxy the leftmost one is the client`() {
        assertEquals(address("10.9.9.9"), clientAddress(address("10.0.0.1"), listOf("10.9.9.9, 10.0.0.2"), proxies))
    }

    @Test
    fun `an entry that does not parse stops the walk at the last address reached`() {
        listOf("203.0.113.9, unknown, 10.0.0.5", "203.0.113.9, example.com, 10.0.0.5", "203.0.113.9,, 10.0.0.5").forEach { header ->
            assertEquals(address("10.0.0.5"), clientAddress(address("10.0.0.1"), listOf(header), proxies), header)
        }
    }

    @Test
    fun `IPv6 addresses and ranges work, with or without brackets`() {
        val remote = address("2001:db8::1")

        assertEquals(address("2a00:1450::5"), clientAddress(remote, listOf("2001:db8:ffff::2, 2a00:1450::5"), proxies))
        assertEquals(address("2a00:1450::5"), clientAddress(remote, listOf("[2a00:1450::5]"), proxies))
        assertEquals(address("2a00:1450::5"), clientAddress(remote, listOf("2a00:1450::5, [2001:db8::7]"), proxies))
        assertEquals(remote, clientAddress(remote, listOf("2a00:1450::5"), trusting("10.0.0.0/8")))
    }

    @Test
    fun `parseTrustedProxies takes addresses and ranges, and refuses everything else at once`() {
        assertEquals(
            TrustedProxies(listOf(Cidr(address("192.0.2.1"), 32), Cidr(address("::1"), 128))).right(),
            parseTrustedProxies(listOf("192.0.2.1", "::1")),
        )

        assertEquals(
            nonEmptyListOf(
                CidrProblem.NotAnAddress("proxy.internal"),
                CidrProblem.PrefixOutOfRange("10.0.0.0/33", 32),
                CidrProblem.PrefixOutOfRange("::/129", 128),
                CidrProblem.NoPrefixLength("10.0.0.0/x"),
            ).left(),
            parseTrustedProxies(listOf("10.0.0.0/8", "proxy.internal", "10.0.0.0/33", "::/129", "10.0.0.0/x")),
        )
    }

    @Test
    fun `a range contains exactly the addresses under its prefix`() {
        val range = trusting("172.16.0.0/12")

        assertTrue(range.trusts(address("172.16.0.1")))
        assertTrue(range.trusts(address("172.31.255.255")))
        assertTrue(!range.trusts(address("172.32.0.0")))
        assertTrue(!range.trusts(address("2001:db8::1")))
        // An IPv4-mapped IPv6 address is the IPv4 address it maps.
        assertTrue(range.trusts(address("::ffff:172.16.0.1")))
    }

    @Test
    fun `parseAddress never looks a name up`() {
        assertEquals(null, parseAddress("localhost"))
        assertEquals(null, parseAddress("example.com"))
        assertEquals(address("127.0.0.1"), parseAddress(" 127.0.0.1 "))
    }
}
