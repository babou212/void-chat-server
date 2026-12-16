package org.voidchat.mvcsample

/** The error codes of the sample's own domain, as every service keeps them. */
object MvcSampleErrorCodes {
    /** 404: there is no thing with this id. */
    const val THING_NOT_FOUND = "thing_not_found"

    /** Every code above, for the error catalog. */
    val ALL: List<String> = listOf(THING_NOT_FOUND)
}
