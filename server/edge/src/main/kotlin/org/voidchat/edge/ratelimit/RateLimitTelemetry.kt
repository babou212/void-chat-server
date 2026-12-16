package org.voidchat.edge.ratelimit

import io.micrometer.core.instrument.Counter
import io.micrometer.core.instrument.MeterRegistry
import java.util.concurrent.atomic.AtomicInteger

/** Name of the counter of decisions made in memory because Redis failed or was skipped. */
const val FALLBACK_METER: String = "voidchat.edge.ratelimit.fallback"

/** Name of the gauge that is 1 while edge limits in memory, 0 while it limits in Redis. */
const val DEGRADED_METER: String = "voidchat.edge.ratelimit.degraded"

/** Name of the counter of refused requests, tagged with the refusing bucket. */
const val REFUSED_METER: String = "voidchat.edge.ratelimit.refused"

/** Metrics of the rate limits. [NONE] reports nothing; edge uses [MicrometerRateLimitTelemetry]. */
interface RateLimitTelemetry {
    /** A decision was made in memory. */
    fun fallback()

    /** Edge now limits in memory ([degraded] true) or in Redis again. */
    fun degraded(degraded: Boolean)

    /** [bucket] refused a request. */
    fun refused(bucket: String)

    companion object {
        val NONE: RateLimitTelemetry =
            object : RateLimitTelemetry {
                override fun fallback() = Unit

                override fun degraded(degraded: Boolean) = Unit

                override fun refused(bucket: String) = Unit
            }
    }
}

/** [RateLimitTelemetry] as Micrometer meters: [FALLBACK_METER], [DEGRADED_METER] and [REFUSED_METER]. */
class MicrometerRateLimitTelemetry(
    private val registry: MeterRegistry,
) : RateLimitTelemetry {
    private val fallbacks: Counter =
        Counter.builder(FALLBACK_METER).description("Rate-limit decisions made in memory, without Redis").register(registry)

    private val degradedState: AtomicInteger =
        checkNotNull(registry.gauge(DEGRADED_METER, AtomicInteger(0))) { "Micrometer returned no gauge state" }

    override fun fallback() = fallbacks.increment()

    override fun degraded(degraded: Boolean) = degradedState.set(if (degraded) 1 else 0)

    override fun refused(bucket: String) =
        Counter
            .builder(REFUSED_METER)
            .description("Requests a rate limit refused")
            .tag("bucket", bucket)
            .register(registry)
            .increment()
}
