package org.voidchat.gateway.session

import arrow.core.Either
import arrow.core.raise.either
import arrow.core.raise.ensure
import kotlinx.collections.immutable.PersistentMap
import kotlinx.collections.immutable.persistentHashMapOf
import org.voidchat.protocol.gateway.GatewayCodec

/**
 * One DISPATCH as a session numbered it: its sequence number [seq], event [type] and [json]. The JSON is the String
 * fanout rendered, shared by every session that got the event; the frame text is only put together when it is sent.
 */
data class BufferedFrame(
    val seq: Long,
    val type: String,
    val json: String,
) {
    /** The frame as the client receives it. */
    fun text(): String = GatewayCodec.dispatch(seq, type, json)
}

/** Why a session cannot be replayed after a sequence number. */
sealed interface ReplayGap {
    /** Frames after [seq] have rolled out of the buffer, whose oldest is [oldest]. */
    data class Evicted(
        val seq: Long,
        val oldest: Long,
    ) : ReplayGap

    /** [seq] is newer than [last], the newest frame the session has. */
    data class Ahead(
        val seq: Long,
        val last: Long,
    ) : ReplayGap
}

/**
 * The last [capacity] frames of a session, for RESUME. Frames are numbered 1, 2, 3 and so on without holes; the
 * buffer holds [first] to [last], and [last] is the session's latest sequence number (0 before its first frame).
 *
 * An immutable value on a persistent map from sequence number to frame, so appending and evicting cost O(log n)
 * and an earlier version stays valid. Two buffers of one capacity that hold the same frames are equal. Only [empty]
 * and [append] make one.
 */
@ConsistentCopyVisibility
data class ReplayBuffer private constructor(
    val capacity: Int,
    private val frames: PersistentMap<Long, BufferedFrame>,
    val last: Long,
) {
    /** The oldest sequence number held; [last] + 1 when the buffer is empty. */
    val first: Long get() = last - frames.size + 1

    val size: Int get() = frames.size

    /** This buffer with the next frame, of [type] with [json], dropping the oldest when full; and that frame. */
    fun append(
        type: String,
        json: String,
    ): Pair<ReplayBuffer, BufferedFrame> {
        val frame = BufferedFrame(last + 1, type, json)
        val added = frames.putting(frame.seq, frame)
        val kept = if (added.size > capacity) added.removing(first) else added
        return ReplayBuffer(capacity, kept, frame.seq) to frame
    }

    /** The frames after [seq], oldest first, or why some of them are missing. */
    fun after(seq: Long): Either<ReplayGap, List<BufferedFrame>> =
        either {
            ensure(seq <= last) { ReplayGap.Ahead(seq, last) }
            ensure(seq >= first - 1) { ReplayGap.Evicted(seq, first) }
            (seq + 1..last).map(frames::getValue)
        }

    companion object {
        /** A buffer for the last [capacity] frames, holding none yet. A capacity below one is a bug in the caller. */
        fun empty(capacity: Int): ReplayBuffer {
            require(capacity > 0) { "A replay buffer holds at least one frame, was $capacity" }
            return ReplayBuffer(capacity, persistentHashMapOf(), last = 0)
        }
    }
}
