package org.voidchat.common.redis

import arrow.core.Either
import arrow.core.getOrElse
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.observation.Observation
import io.micrometer.observation.ObservationRegistry

/**
 * [LeaseTelemetry] on Micrometer. Each round is an observation named [UPKEEP], which becomes a trace span where
 * tracing is set up, and is counted in [EVENTS], tagged with the lease and the event. Common brings Micrometer;
 * without a registry bean the counts go to no registry and the observations are no-ops.
 */
class MicrometerLeaseTelemetry(
    private val meters: MeterRegistry?,
    private val observations: ObservationRegistry,
) : LeaseTelemetry {
    override suspend fun <A> track(
        lease: String,
        eventOf: (A) -> LeaseEvent,
        attempt: suspend () -> A,
    ): A {
        val observation = Observation.createNotStarted(UPKEEP, observations).lowCardinalityKeyValue(LEASE_TAG, lease).start()
        return try {
            // Either.catch lets cancellation through, so a stopped job is not reported as an error.
            Either
                .catch { attempt() }
                .onRight { result -> count(observation, lease, eventOf(result)) }
                .onLeft(observation::error)
                .getOrElse { failure -> throw failure }
        } finally {
            observation.stop()
        }
    }

    private fun count(
        observation: Observation,
        lease: String,
        event: LeaseEvent,
    ) {
        observation.lowCardinalityKeyValue(EVENT_TAG, event.tag)
        meters?.counter(EVENTS, LEASE_TAG, lease, EVENT_TAG, event.tag)?.increment()
    }

    companion object {
        const val UPKEEP = "voidchat.lease.upkeep"
        const val EVENTS = "voidchat.lease.events"
        const val LEASE_TAG = "lease"
        const val EVENT_TAG = "event"
    }
}
