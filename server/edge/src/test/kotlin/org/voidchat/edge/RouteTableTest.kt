package org.voidchat.edge

import arrow.core.left
import arrow.core.nonEmptyListOf
import arrow.core.right
import arrow.core.toNonEmptyListOrNull
import org.voidchat.edge.RouteProblem.BadUpstream
import org.voidchat.edge.RouteProblem.DuplicateId
import org.voidchat.edge.RouteProblem.InvalidPath
import org.voidchat.edge.RouteProblem.NoPaths
import org.voidchat.edge.RouteProblem.NotUnderApi
import org.voidchat.edge.RouteProblem.Shadowed
import java.net.URI
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertIs
import kotlin.test.assertTrue

class RouteTableTest {
    private fun route(
        id: String,
        vararg paths: String,
        uri: String = "http://localhost:8101",
    ) = RouteSpec(id = id, paths = paths.toList(), uri = URI(uri))

    @Test
    fun `the starting table and the reference table's most-specific-first order are valid`() {
        val routes =
            listOf(
                route("canary", "/api/v1/canary/**"),
                route("identity", "/api/v1/auth/**", "/api/v1/oauth2/authorizations/**", uri = "http://localhost:8110"),
                route("messaging-dms", "/api/v1/users/@me/channels/**", uri = "http://localhost:8113"),
                route("user", "/api/v1/users/**", uri = "http://localhost:8111"),
                route("search", "/api/v1/channels/{id}/messages/search", uri = "https://search.internal"),
                route("messaging", "/api/v1/channels/{id}/messages/**", "/api/v1/channels/{id}/typing", uri = "http://localhost:8113"),
                route("guild", "/api/v1/channels/**", "/api/v1/guilds/**", "/api/v1/invites/**", uri = "http://localhost:8112"),
            )

        assertEquals(routes.right(), validateRoutes(routes))
    }

    @Test
    fun `a path outside api v1 is NotUnderApi, so a gRPC method can never be routed`() {
        val routes = listOf(route("probe", "/voidchat.testing.v1.ProbeService/**", "/api/v2/things/**", "/api/v1"))

        assertEquals(
            nonEmptyListOf(
                NotUnderApi("/voidchat.testing.v1.ProbeService/**"),
                NotUnderApi("/api/v2/things/**"),
                NotUnderApi("/api/v1"),
            ).left(),
            validateRoutes(routes),
        )
    }

    @Test
    fun `an upstream that is not plain http or https is BadUpstream`() {
        val bad = listOf("lb://canary", "ftp://localhost:8101", "localhost:8101", "http:///no-host")
        val routes = bad.mapIndexed { index, uri -> route("r$index", "/api/v1/r$index/**", uri = uri) }

        assertEquals(checkNotNull(bad.map { BadUpstream(URI(it)) }.toNonEmptyListOrNull()).left(), validateRoutes(routes))
    }

    @Test
    fun `two routes with one id are DuplicateId`() {
        val routes = listOf(route("canary", "/api/v1/canary/**"), route("canary", "/api/v1/pings/**"))

        assertEquals(nonEmptyListOf(DuplicateId("canary")).left(), validateRoutes(routes))
    }

    @Test
    fun `a route without paths is NoPaths, and a path that does not parse is InvalidPath`() {
        val routes = listOf(route("empty"), route("broken", "/api/v1/{unclosed/**"))

        val problems = validateRoutes(routes).leftOrNull().orEmpty()

        assertEquals(NoPaths("empty"), problems.first())
        val invalid = assertIs<InvalidPath>(problems.drop(1).single())
        assertEquals("/api/v1/{unclosed/**", invalid.path)
        // The parser's own reason, for the startup failure.
        assertTrue(invalid.reason.isNotBlank())
    }

    @Test
    fun `a catch-all before a more specific path is Shadowed, whatever its variables are called`() {
        val routes =
            listOf(
                route("guild", "/api/v1/channels/{channel}/**", "/api/v1/users/*"),
                route("messaging", "/api/v1/channels/{id}/messages/**", "/api/v1/users/@me"),
                route("guild-again", "/api/v1/channels/**"),
            )

        assertEquals(
            nonEmptyListOf(
                Shadowed(earlier = "/api/v1/channels/{channel}/**", later = "/api/v1/channels/{id}/messages/**"),
                Shadowed(earlier = "/api/v1/users/*", later = "/api/v1/users/@me"),
            ).left(),
            validateRoutes(routes),
        )
    }

    @Test
    fun `a single-segment wildcard before a catch-all of the same prefix is not shadowing`() {
        val routes = listOf(route("a", "/api/v1/things/*"), route("b", "/api/v1/things/**"))

        assertEquals(routes.right(), validateRoutes(routes))
    }

    @Test
    fun `every problem is reported together`() {
        val routes =
            listOf(
                route("a", "/api/v1/channels/**", uri = "lb://guild"),
                route("a", "/oauth2/**", "/api/v1/channels/{id}/messages"),
            )

        assertEquals(
            nonEmptyListOf(
                NotUnderApi("/oauth2/**"),
                BadUpstream(URI("lb://guild")),
                DuplicateId("a"),
                Shadowed(earlier = "/api/v1/channels/**", later = "/api/v1/channels/{id}/messages"),
            ).left(),
            validateRoutes(routes),
        )
    }

    @Test
    fun `describe names every problem`() {
        val text = describe(nonEmptyListOf(NotUnderApi("/x"), BadUpstream(URI("lb://y")), DuplicateId("z"), Shadowed("/a/**", "/a/b")))

        listOf("/x", "lb://y", "z", "/a/**", "/a/b").forEach { assertTrue(it in text, "\"$it\" missing from: $text") }
    }
}
