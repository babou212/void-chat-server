package org.voidchat.common.redis

/** How one round of a lease's upkeep ended. */
enum class LeaseEvent(
    val tag: String,
) {
    /** Took a lease. */
    ACQUIRED("acquired"),

    /** Extended a lease it held. */
    RENEWED("renewed"),

    /** A renewal found the lease gone or held by someone else, or could not reach Redis. */
    LOST("lost"),

    /** Every lease it could take is held by someone else. */
    UNAVAILABLE("unavailable"),

    /** Redis could not be reached, or did not answer, while taking or giving back a lease. */
    FAILED("failed"),

    /** Gave a lease back. */
    RELEASED("released"),
}

/**
 * Metrics and trace spans for the background jobs that keep leases. [NONE] does nothing; services with Micrometer
 * get [MicrometerLeaseTelemetry] from the auto-configuration.
 */
interface LeaseTelemetry {
    /** Runs [attempt], one round of the upkeep of [lease], and reports the [LeaseEvent] that [eventOf] makes of its result. */
    suspend fun <A> track(
        lease: String,
        eventOf: (A) -> LeaseEvent,
        attempt: suspend () -> A,
    ): A

    companion object {
        val NONE: LeaseTelemetry =
            object : LeaseTelemetry {
                override suspend fun <A> track(
                    lease: String,
                    eventOf: (A) -> LeaseEvent,
                    attempt: suspend () -> A,
                ): A = attempt()
            }
    }
}
