package org.voidchat.gateway.connection

import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.receiveAsFlow

/** How [OutboundQueue.offer] went. */
enum class Offer {
    /** Queued. */
    ACCEPTED,

    /** The queue holds its limit of frames: the client reads too slowly. */
    FULL,

    /** The connection is closing; the frame was dropped. */
    CLOSED,
}

/**
 * The frames waiting to be written to one socket, at most [limit] of them, and how the socket ends. The node and the
 * connection both offer frames to it from any thread. [close] ends it: with [Ending.Close] the frames already queued
 * go out and then the close frame; with [Ending.Gone] the socket is already gone.
 */
class OutboundQueue(
    limit: Int,
) {
    private val frames = Channel<String>(limit)
    private val ending = CompletableDeferred<Ending>()

    fun offer(frame: String): Offer {
        val result = frames.trySend(frame)
        return when {
            result.isSuccess -> Offer.ACCEPTED
            result.isClosed -> Offer.CLOSED
            else -> Offer.FULL
        }
    }

    /** Ends the queue as [how] says. Only the first call counts. */
    fun close(how: Ending) {
        if (ending.complete(how)) frames.close()
    }

    /** The queued frames, in order, until the queue is closed and drained. Collected once, by the socket's writer. */
    fun frames(): Flow<String> = frames.receiveAsFlow()

    /** Waits for [close], and returns how the queue ended. */
    suspend fun closed(): Ending = ending.await()
}
