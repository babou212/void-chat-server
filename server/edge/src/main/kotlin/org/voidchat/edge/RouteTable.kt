package org.voidchat.edge

import arrow.core.Either
import arrow.core.EitherNel
import arrow.core.NonEmptyList
import arrow.core.left
import arrow.core.right
import arrow.core.toNonEmptyListOrNull
import org.springframework.http.server.PathContainer
import org.springframework.web.util.pattern.PathPattern
import org.springframework.web.util.pattern.PathPatternParser
import org.springframework.web.util.pattern.PatternParseException
import java.net.URI

/** Every routed path starts with this, so nothing else, such as a gRPC method path, can ever be routed. */
const val API_PREFIX: String = "/api/v1/"

/** Why a route table cannot be used. edge refuses to start on any of these. */
sealed interface RouteProblem {
    /** [path] is not under [API_PREFIX]. */
    data class NotUnderApi(
        val path: String,
    ) : RouteProblem

    /** [path] is not a valid Spring path pattern, for the parser's [reason]. */
    data class InvalidPath(
        val path: String,
        val reason: String,
    ) : RouteProblem

    /** [uri] is not an `http` or `https` address with a host. */
    data class BadUpstream(
        val uri: URI,
    ) : RouteProblem

    /** More than one route is called [id]. */
    data class DuplicateId(
        val id: String,
    ) : RouteProblem

    /** Route [id] has no paths, so it would never match. */
    data class NoPaths(
        val id: String,
    ) : RouteProblem

    /** [earlier] matches every request [later] would, so the more specific [later] would never be reached. */
    data class Shadowed(
        val earlier: String,
        val later: String,
    ) : RouteProblem
}

/**
 * [routes] when they make a usable table, otherwise every problem found. Pure. A table is usable when each route has
 * paths, every path parses and is under [API_PREFIX], every upstream is plain http or https, ids are unique, and no
 * earlier pattern matches every request a later one would (a catch-all under `/x/` before a more specific `/x/y`).
 */
fun validateRoutes(routes: List<RouteSpec>): EitherNel<RouteProblem, List<RouteSpec>> {
    val problems =
        noPaths(routes) + invalidPaths(routes) + notUnderApi(routes) + badUpstreams(routes) + duplicateIds(routes) + shadowed(routes)
    return problems.toNonEmptyListOrNull()?.left() ?: routes.right()
}

/** [problems] as one message, for the startup failure. */
fun describe(problems: NonEmptyList<RouteProblem>): String =
    problems.joinToString(prefix = "voidchat.edge.routes is not a usable route table:\n", separator = "\n") { problem ->
        "  - " +
            when (problem) {
                is RouteProblem.NotUnderApi -> "${problem.path} is not under $API_PREFIX"
                is RouteProblem.InvalidPath -> "${problem.path} is not a valid path pattern: ${problem.reason}"
                is RouteProblem.BadUpstream -> "${problem.uri} is not an http or https address with a host"
                is RouteProblem.DuplicateId -> "more than one route is called ${problem.id}"
                is RouteProblem.NoPaths -> "route ${problem.id} has no paths"
                is RouteProblem.Shadowed -> "${problem.earlier} comes before, and hides, the more specific ${problem.later}"
            }
    }

/**
 * True when the pattern [earlier] matches every request the pattern [later] matches, so [later] must come first. The
 * later pattern's text, without a trailing catch-all, is matched as a path: a variable or wildcard segment in it is then
 * one literal segment, which any variable or wildcard of [earlier] matches too.
 */
fun shadows(
    earlier: PathPattern,
    later: String,
): Boolean = earlier.matches(PathContainer.parsePath(later.removeSuffix(CATCH_ALL).ifEmpty { "/" }))

private const val CATCH_ALL = "/**"

private val UPSTREAM_SCHEMES = setOf("http", "https")

/** [path] parsed as a route path, or the parser's reason it is not one. */
private fun parsePattern(path: String): Either<String, PathPattern> =
    Either
        .catchOrThrow<PatternParseException, PathPattern> { PathPatternParser.defaultInstance.parse(path) }
        .mapLeft { it.message ?: it.javaClass.name }

private fun noPaths(routes: List<RouteSpec>): List<RouteProblem> = routes.filter { it.paths.isEmpty() }.map { RouteProblem.NoPaths(it.id) }

private fun invalidPaths(routes: List<RouteSpec>): List<RouteProblem> =
    routes.flatMap { it.paths }.mapNotNull { path -> parsePattern(path).leftOrNull()?.let { RouteProblem.InvalidPath(path, it) } }

private fun notUnderApi(routes: List<RouteSpec>): List<RouteProblem> =
    routes.flatMap { it.paths }.filterNot { it.startsWith(API_PREFIX) }.map(RouteProblem::NotUnderApi)

private fun badUpstreams(routes: List<RouteSpec>): List<RouteProblem> =
    routes
        .map { it.uri }
        .filterNot { it.scheme?.lowercase() in UPSTREAM_SCHEMES && !it.host.isNullOrEmpty() }
        .map(RouteProblem::BadUpstream)

private fun duplicateIds(routes: List<RouteSpec>): List<RouteProblem> =
    routes
        .groupingBy { it.id }
        .eachCount()
        .filterValues { it > 1 }
        .keys
        .map(RouteProblem::DuplicateId)

private fun shadowed(routes: List<RouteSpec>): List<RouteProblem> =
    routes.withIndex().flatMap { (index, earlierRoute) ->
        routes.drop(index + 1).flatMap { laterRoute ->
            earlierRoute.paths.flatMap { earlier ->
                val pattern = parsePattern(earlier).getOrNull()
                laterRoute.paths
                    .filter { later -> pattern != null && shadows(pattern, later) }
                    .map { later -> RouteProblem.Shadowed(earlier = earlier, later = later) }
            }
        }
    }
