package org.voidchat.edge

/** Which of edge's two host names a request is for. */
enum class HostKind {
    /** The API host: the route table and edge's own `GET /api/v1/gateway`. */
    API,

    /** The sign-in host, routed to identity as a whole. */
    AUTH,
}

/**
 * The kind of host [host] is, given the sign-in host's name [authHost]: host names are compared without case, and any
 * other host, or none, is the API host. [host] carries no port (it is the request URI's host).
 */
fun hostKindOf(
    host: String?,
    authHost: String,
): HostKind = if (host != null && host.equals(authHost, ignoreCase = true)) HostKind.AUTH else HostKind.API
