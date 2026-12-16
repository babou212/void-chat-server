package org.voidchat.protocol

import kotlinx.serialization.Serializable

/**
 * The body of every REST error, served as `application/problem+json`: the RFC 9457 fields plus [code], a stable
 * machine-readable name such as `invalid_token`. [errors] lists the fields a validation error is about and is left
 * out of the JSON when empty. A 429 `rate_limited` also has [retryAfter], the seconds to wait before trying again,
 * and [global], true when the limit is the user's limit across all routes rather than this route's; both are left
 * out of every other problem.
 */
@Serializable
data class ProblemBody(
    val type: String,
    val title: String,
    val status: Int,
    val code: String,
    val detail: String? = null,
    val instance: String? = null,
    val errors: List<FieldError> = emptyList(),
    val retryAfter: Double? = null,
    val global: Boolean? = null,
)

/** One invalid field of a request: [pointer] is a JSON Pointer into the request body, such as `#/username`, as in RFC 9457. */
@Serializable
data class FieldError(
    val pointer: String,
    val code: String,
    val detail: String,
)
