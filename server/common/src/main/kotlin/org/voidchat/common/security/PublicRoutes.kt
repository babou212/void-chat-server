package org.voidchat.common.security

import org.springframework.http.HttpMethod

/** A route open to everyone: requests with [method], or any method when it is null, to paths matching the Spring path pattern [path]. */
data class PublicRoute(
    val method: HttpMethod?,
    val path: String,
)

/**
 * The routes a service opens to everyone, declared as a bean next to its routes, such as
 * `@Bean fun publicRoutes() = PublicRoutes(PublicRoute(HttpMethod.POST, "/api/v1/auth/register"))`. A service may
 * declare several; their routes add up.
 *
 * On both web stacks the chassis permits these routes to everyone and never reads their bearer token: the request goes
 * on unauthenticated, as if it had no token. Apps send their access token everywhere, an expired one included, and a
 * public route must not turn that into a 401, as edge's open routes do not. A route opened with `permitAll()` in a
 * `Customizer` would still read the token, and refuse a stale one, so services open routes this way only.
 */
data class PublicRoutes(
    val routes: List<PublicRoute>,
) {
    constructor(vararg routes: PublicRoute) : this(routes.toList())
}

/** Every route of [declared], the service's [PublicRoutes] beans in order. Pure. */
fun publicRoutesOf(declared: List<PublicRoutes>): List<PublicRoute> = declared.flatMap { it.routes }
