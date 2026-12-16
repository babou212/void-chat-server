package org.voidchat.common.testing

import kotlinx.coroutines.delay
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.TimeMark
import kotlin.time.TimeSource

/** Checks [condition] every [interval] until it holds or [timeout] has passed, and returns whether it held. */
suspend fun eventually(
    timeout: Duration,
    interval: Duration = 50.milliseconds,
    condition: suspend () -> Boolean,
): Boolean = eventuallyFound(timeout, interval) { Unit.takeIf { condition() } } != null

/** Calls [find] every [interval] until it finds something or [timeout] has passed, and returns what it found, or null. */
suspend fun <A : Any> eventuallyFound(
    timeout: Duration,
    interval: Duration = 50.milliseconds,
    find: suspend () -> A?,
): A? = findUntil(TimeSource.Monotonic.markNow() + timeout, interval, find)

private tailrec suspend fun <A : Any> findUntil(
    deadline: TimeMark,
    interval: Duration,
    find: suspend () -> A?,
): A? {
    val found = find()
    return when {
        found != null -> found
        deadline.hasPassedNow() -> null
        else -> {
            delay(interval)
            findUntil(deadline, interval, find)
        }
    }
}
