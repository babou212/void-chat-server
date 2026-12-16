package org.voidchat.gateway.session

import arrow.core.Either
import org.voidchat.protocol.Snowflake
import java.time.Duration
import java.time.Instant

/** A WebSocket connection to this node, numbered in the order they arrive. */
@JvmInline
value class ConnectionId(
    val value: Long,
)

/** Whether a session has a socket. */
sealed interface Link {
    /** Frames go out on [connection]. */
    data class Attached(
        val connection: ConnectionId,
    ) : Link

    /** The socket went away at [since]; frames are only buffered until RESUME or the resume window ends. */
    data class Detached(
        val since: Instant,
    ) : Link
}

/**
 * A session on this node: user [userId]'s sequence counter and [buffer] of recent frames, and whether a socket
 * carries it. Every frame is numbered and buffered, attached or not, so RESUME can replay what a dropped socket missed.
 */
data class Session(
    val id: SessionId,
    val userId: Snowflake,
    val buffer: ReplayBuffer,
    val link: Link,
) {
    /** The sequence number of the latest frame, 0 before the first. */
    val lastSeq: Long get() = buffer.last

    /** The socket carrying this session, or null while detached. */
    val connection: ConnectionId? get() = (link as? Link.Attached)?.connection

    /** This session with the next frame, an event of [type] with [json], numbered and buffered; and that frame. */
    fun deliver(
        type: String,
        json: String,
    ): Pair<Session, BufferedFrame> {
        val (next, frame) = buffer.append(type, json)
        return copy(buffer = next) to frame
    }

    /** The frames after [seq], for RESUME, or the gap that makes it impossible. */
    fun resume(seq: Long): Either<ReplayGap, List<BufferedFrame>> = buffer.after(seq)

    fun attach(connection: ConnectionId): Session = copy(link = Link.Attached(connection))

    /** Detached since [now], or since earlier if it already was. */
    fun detach(now: Instant): Session = if (link is Link.Detached) this else copy(link = Link.Detached(now))

    /** Whether, at [now], it has been detached for [resumeWindow] or longer. */
    fun expired(
        now: Instant,
        resumeWindow: Duration,
    ): Boolean = link is Link.Detached && !now.isBefore(link.since + resumeWindow)

    companion object {
        /** A new session of [userId] on [connection], keeping its last [bufferSize] frames. */
        fun open(
            id: SessionId,
            userId: Snowflake,
            connection: ConnectionId,
            bufferSize: Int,
        ): Session = Session(id, userId, ReplayBuffer.empty(bufferSize), Link.Attached(connection))
    }
}
