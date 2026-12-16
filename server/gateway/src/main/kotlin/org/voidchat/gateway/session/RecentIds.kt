package org.voidchat.gateway.session

import kotlinx.collections.immutable.PersistentSet
import kotlinx.collections.immutable.persistentSetOf
import java.util.UUID

/**
 * The ids of the last [capacity] events a node delivered. fanout delivers at least once, so an id seen here is a
 * repeat. An immutable value on an insertion-ordered persistent set: remembering an id costs O(log n), and the oldest
 * id goes once there are more than [capacity].
 *
 * Two windows of one capacity that hold the same ids are equal, as sets are: the order the ids came in, which decides
 * which goes first, is not compared. Only [empty] and [remember] make one.
 */
@ConsistentCopyVisibility
data class RecentIds private constructor(
    val capacity: Int,
    private val ids: PersistentSet<UUID>,
) {
    val size: Int get() = ids.size

    operator fun contains(id: UUID): Boolean = id in ids

    /** These ids with [id] as the newest, dropping the oldest beyond [capacity]. An id already held changes nothing. */
    fun remember(id: UUID): RecentIds =
        if (id in ids) {
            this
        } else {
            val added = ids.adding(id)
            RecentIds(capacity, if (added.size > capacity) added.removing(added.first()) else added)
        }

    companion object {
        /** The default window: the last 65,536 ids. */
        const val DEFAULT_CAPACITY: Int = 65_536

        /** Remembers no id yet. A capacity below one is a bug in the caller. */
        fun empty(capacity: Int = DEFAULT_CAPACITY): RecentIds {
            require(capacity > 0) { "RecentIds holds at least one id, was $capacity" }
            return RecentIds(capacity, persistentSetOf())
        }
    }
}
