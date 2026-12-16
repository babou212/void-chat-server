package org.voidchat.gateway.node

import arrow.core.Either
import kotlinx.coroutines.CompletableDeferred
import org.voidchat.common.redis.NodeRef
import org.voidchat.gateway.connection.OutboundQueue
import org.voidchat.gateway.session.ConnectionId
import org.voidchat.gateway.session.SessionId
import org.voidchat.protocol.Snowflake

/** What the node's actor is asked to do, one at a time, in the order asked. */
sealed interface NodeCommand {
    /** A command whose caller waits for [reply]. */
    sealed interface Asking<A> : NodeCommand {
        val reply: CompletableDeferred<A>
    }

    /** A change of slot, from the slot lease. These have a queue of their own, which the actor reads first. */
    sealed interface Slot : Asking<Unit>

    /** Socket [connection] opened; its frames go to [output]. */
    data class Connected(
        val connection: ConnectionId,
        val output: OutboundQueue,
    ) : NodeCommand

    /** Socket [connection] is gone or closing. */
    data class Disconnected(
        val connection: ConnectionId,
    ) : NodeCommand

    /** IDENTIFY by [userId] on [connection]: the new session's id once READY is queued, or why there is none. */
    data class Identify(
        val connection: ConnectionId,
        val userId: Snowflake,
        override val reply: CompletableDeferred<Either<IdentifyRefused, SessionId>>,
    ) : Asking<Either<IdentifyRefused, SessionId>>

    /** The registry writer added the route entry session [sessionId] waits for, if [written]; Redis did not confirm it if not. */
    data class RouteWritten(
        val sessionId: SessionId,
        val written: Boolean,
    ) : NodeCommand

    /** RESUME by [userId] on [connection] of [sessionId] after frame [seq]. */
    data class Resume(
        val connection: ConnectionId,
        val userId: Snowflake,
        val sessionId: SessionId,
        val seq: Long,
        override val reply: CompletableDeferred<Either<InvalidSession, SessionId>>,
    ) : Asking<Either<InvalidSession, SessionId>>

    /** An inbox record to deliver. */
    data class Deliver(
        val delivery: InboxDelivery,
    ) : NodeCommand

    /** Time to remove expired sessions. */
    data object Sweep : NodeCommand

    /** The node holds slot and epoch [node], and its inbox reader is positioned there. */
    data class SlotClaimed(
        val node: NodeRef,
        override val reply: CompletableDeferred<Unit>,
    ) : Slot

    /** The node lost its slot lease. */
    data class SlotLost(
        override val reply: CompletableDeferred<Unit>,
    ) : Slot
}
