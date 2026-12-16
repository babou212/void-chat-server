package org.voidchat.edge

/**
 * The codes of the errors edge produces itself, in the `code` of a problem body; the chassis's are in
 * `CommonErrorCodes` (401 `unauthenticated` and `invalid_token` among them). Codes are part of the API: once
 * released they never change.
 */
object EdgeErrorCodes {
    /** 404: no route at this address on this host. */
    const val UNKNOWN_ROUTE = "unknown_route"

    /** 413: the request body is larger than edge passes on (`voidchat.edge.max-body`). */
    const val PAYLOAD_TOO_LARGE = "payload_too_large"

    /** 503: the service that owns the route cannot be reached, or dropped the connection before answering. */
    const val UPSTREAM_UNAVAILABLE = "upstream_unavailable"

    /** 504: the service that owns the route did not answer within the route's timeout. */
    const val UPSTREAM_TIMEOUT = "upstream_timeout"

    /**
     * 429: a rate limit refused the request. `retry_after` is how many seconds to wait, and `global` says whether the
     * global per-user limit refused it rather than the route's own.
     */
    const val RATE_LIMITED = "rate_limited"

    /** Every code above, for the error catalog. */
    val ALL: List<String> = listOf(UNKNOWN_ROUTE, PAYLOAD_TOO_LARGE, UPSTREAM_UNAVAILABLE, UPSTREAM_TIMEOUT, RATE_LIMITED)
}
