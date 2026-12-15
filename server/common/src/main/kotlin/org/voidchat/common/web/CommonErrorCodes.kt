package org.voidchat.common.web

/**
 * Every error code the REST chassis itself puts in the `code` of a problem body. Codes are part of the API: once
 * released they never change. Each service keeps the codes of its own domain errors in one file the same way, and
 * VOID-097 turns these files into the error catalog.
 *
 * The `code` of a field in a validation error (`FieldError.code`) is the bean-validation constraint in snake_case,
 * such as `not_blank` or `size`.
 */
object CommonErrorCodes {
    /** 401: the request carries no bearer token. */
    const val UNAUTHENTICATED = "unauthenticated"

    /** 401: the bearer token is malformed, expired, or not ours (wrong key, issuer, audience or subject). */
    const val INVALID_TOKEN = "invalid_token"

    /** 400: the request carries its token more than once, which RFC 6750 forbids. */
    const val INVALID_REQUEST = "invalid_request"

    /** 403: the token does not grant the scope the route needs. */
    const val INSUFFICIENT_SCOPE = "insufficient_scope"

    /** 400: fields of the request are invalid; `errors` lists them. */
    const val VALIDATION_FAILED = "validation_failed"

    /** 400: the request cannot be read, such as a body that is not the expected JSON. */
    const val BAD_REQUEST = "bad_request"

    /** 403: refused by the framework for another reason than a scope. */
    const val FORBIDDEN = "forbidden"

    /** 404: no route or resource at this address. */
    const val NOT_FOUND = "not_found"

    /** 405: the route exists but not with this method; the `Allow` header lists the methods it takes. */
    const val METHOD_NOT_ALLOWED = "method_not_allowed"

    /** 406: the route cannot answer in a media type the `Accept` header allows. */
    const val NOT_ACCEPTABLE = "not_acceptable"

    /** 409: the framework reported a conflict. */
    const val CONFLICT = "conflict"

    /** 413: the body is larger than the server accepts. */
    const val CONTENT_TOO_LARGE = "content_too_large"

    /** 415: the body's content type is not one the route reads. */
    const val UNSUPPORTED_MEDIA_TYPE = "unsupported_media_type"

    /** Any other 4xx status the framework reports. */
    const val CLIENT_ERROR = "client_error"

    /** 500: an unexpected error. The detail is generic; the cause is only in the log, under the request id. */
    const val INTERNAL_ERROR = "internal_error"

    /** 503: the service cannot answer for now. */
    const val UNAVAILABLE = "unavailable"

    /** Every code above, for the error catalog. */
    val ALL: List<String> =
        listOf(
            UNAUTHENTICATED,
            INVALID_TOKEN,
            INVALID_REQUEST,
            INSUFFICIENT_SCOPE,
            VALIDATION_FAILED,
            BAD_REQUEST,
            FORBIDDEN,
            NOT_FOUND,
            METHOD_NOT_ALLOWED,
            NOT_ACCEPTABLE,
            CONFLICT,
            CONTENT_TOO_LARGE,
            UNSUPPORTED_MEDIA_TYPE,
            CLIENT_ERROR,
            INTERNAL_ERROR,
            UNAVAILABLE,
        )
}
