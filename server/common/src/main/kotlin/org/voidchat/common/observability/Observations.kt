package org.voidchat.common.observability

import arrow.core.Either
import arrow.core.getOrElse
import io.micrometer.observation.Observation

/**
 * Runs [block] in [this] started observation and stops it afterwards, whatever happens. What [block] throws is the
 * observation's error, and is thrown on; cancellation passes through unrecorded, so stopping a coroutine is no error.
 */
suspend fun <A> Observation.observeSuspending(block: suspend () -> A): A =
    try {
        Either.catch { block() }.onLeft(::error).getOrElse { throw it }
    } finally {
        stop()
    }
