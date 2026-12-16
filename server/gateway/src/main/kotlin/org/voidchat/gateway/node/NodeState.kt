package org.voidchat.gateway.node

import arrow.core.Either
import arrow.core.left
import arrow.core.raise.either
import arrow.core.raise.ensure
import arrow.core.raise.ensureNotNull
import arrow.core.right
import kotlinx.collections.immutable.PersistentMap
import kotlinx.collections.immutable.PersistentSet
import kotlinx.collections.immutable.persistentHashMapOf
import kotlinx.collections.immutable.persistentHashSetOf
import kotlinx.collections.immutable.persistentSetOf
import org.voidchat.common.redis.NodeRef
import org.voidchat.gateway.connection.CloseReason
import org.voidchat.gateway.session.ConnectionId
import org.voidchat.gateway.session.RecentIds
import org.voidchat.gateway.session.ReplayGap
import org.voidchat.gateway.session.Session
import org.voidchat.gateway.session.SessionId
import org.voidchat.protocol.ProtocolJson
import org.voidchat.protocol.Snowflake
import org.voidchat.protocol.gateway.CloseCode
import org.voidchat.protocol.gateway.DispatchTypes
import org.voidchat.protocol.gateway.GatewayCodec
import org.voidchat.protocol.gateway.ReadyDto
import java.time.Duration
import java.time.Instant

/** Something a transition asks the shell to do, in order. */
sealed interface Effect {
    /** Queue [frame] on [connection]. */
    data class Send(
        val connection: ConnectionId,
        val frame: String,
    ) : Effect

    /** Close [connection] for [reason], after the frames already queued on it. */
    data class Close(
        val connection: ConnectionId,
        val reason: CloseReason,
    ) : Effect

    /** A change to the routing registry. The node's registry writer makes them one at a time, in order, off the actor. */
    sealed interface Route : Effect

    /** Add [node] to user [userId]'s route set for session [sessionId], which waits for it until RouteWritten comes back. */
    data class AddRoute(
        val userId: Snowflake,
        val node: NodeRef,
        val sessionId: SessionId,
    ) : Route

    /** Remove [node] from user [userId]'s route set. */
    data class RemoveRoute(
        val userId: Snowflake,
        val node: NodeRef,
    ) : Route
}

/** A node's next [state] and the [effects] that go with it, to be run in order. */
data class Transition(
    val state: NodeState,
    val effects: List<Effect> = emptyList(),
) {
    /** This transition followed by [next], applied to its state; the effects of both, in order. */
    fun andThen(next: (NodeState) -> Transition): Transition = next(state).let { Transition(it.state, effects + it.effects) }
}

/** Fixed settings of a node: what READY says, and the sizes and windows of its sessions and dedupe memory. */
data class NodeSettings(
    val resumeUrl: String,
    val replayBufferSize: Int,
    val resumeWindow: Duration,
    val recentEventIds: Int = RecentIds.DEFAULT_CAPACITY,
)

/** Why IDENTIFY made no session. */
sealed interface IdentifyRefused {
    /** The node holds no inbox slot, so it could not deliver to the session. */
    data object NoSlot : IdentifyRefused

    /** The socket closed, or the node lost its slot, before the session was ready. */
    data object ConnectionGone : IdentifyRefused

    /** Redis did not confirm the user's route entry, so fanout would send the session nothing. */
    data object Unrouted : IdentifyRefused

    /** More frames arrived while the route entry was written than the session's replay buffer holds, so READY is lost. */
    data object FellBehind : IdentifyRefused
}

/** Why RESUME failed. The client gets INVALID_SESSION and identifies again. */
sealed interface InvalidSession {
    /** No session with that id on this node: never was, expired, dropped with the slot, or not ready yet. */
    data object Unknown : InvalidSession

    /** The session belongs to another user than the token's. */
    data object OtherUser : InvalidSession

    /** The session was detached for longer than the resume window. */
    data object Expired : InvalidSession

    /** The frames the client needs are not in the buffer. */
    data class Gap(
        val gap: ReplayGap,
    ) : InvalidSession

    /** The socket closed before the node got to it. */
    data object ConnectionGone : InvalidSession
}

/** Why an inbox record reached no session. */
sealed interface Undelivered {
    /** Its event id was delivered before. */
    data object Duplicate : Undelivered

    /** It is not for a list of users. */
    data object NotForUsers : Undelivered
}

/** What became of an inbox record, as metrics and spans name it in [tag]. */
enum class InboxOutcome(
    val tag: String,
) {
    /** It went to every session here of its users, if they have any. */
    DELIVERED("delivered"),

    /** Its event id was delivered before. */
    DUPLICATE("duplicate"),

    /** It is not for a list of users. */
    IGNORED("ignored"),
}

/** The outcome of an inbox record that [NodeState.deliver] answered with this. */
fun Either<Undelivered, Transition>.outcome(): InboxOutcome =
    fold(
        ifLeft = { undelivered ->
            when (undelivered) {
                Undelivered.Duplicate -> InboxOutcome.DUPLICATE
                Undelivered.NotForUsers -> InboxOutcome.IGNORED
            }
        },
        ifRight = { InboxOutcome.DELIVERED },
    )

/** How IDENTIFY ends once its route entry is written or not: the node's [transition], and the [answer] for the socket. */
data class RouteOutcome(
    val transition: Transition,
    val answer: Either<IdentifyRefused, SessionId>,
)

/**
 * Everything a gateway node holds about its clients, as one immutable value: its slot ([node], null while it holds
 * none), its open sockets, its sessions with indexes by user and by socket, the sessions still waiting for their
 * user's route entry ([awaitingRoute]), and the ids of the events it delivered last. Every change is a pure function
 * returning a [Transition]; the node's actor runs the effects.
 */
data class NodeState(
    val settings: NodeSettings,
    val node: NodeRef? = null,
    val connections: PersistentSet<ConnectionId> = persistentHashSetOf(),
    val sessions: PersistentMap<SessionId, Session> = persistentHashMapOf(),
    val sessionsByUser: PersistentMap<Snowflake, PersistentSet<SessionId>> = persistentHashMapOf(),
    val sessionsByConnection: PersistentMap<ConnectionId, SessionId> = persistentHashMapOf(),
    val awaitingRoute: PersistentSet<SessionId> = persistentHashSetOf(),
    val recentIds: RecentIds = RecentIds.empty(settings.recentEventIds),
) {
    /** The ids of user [userId]'s sessions on this node. */
    fun sessionsOf(userId: Snowflake): PersistentSet<SessionId> = sessionsByUser[userId] ?: persistentSetOf()

    /** The session [connection] carries, if any. */
    fun sessionOn(connection: ConnectionId): Session? = sessionsByConnection[connection]?.let(sessions::get)

    /** Whether user [userId]'s route entry is written: one of their sessions here does not wait for it. */
    fun routed(userId: Snowflake): Boolean = sessionsOf(userId).any { it !in awaitingRoute }

    /** A socket opened. */
    fun connect(connection: ConnectionId): NodeState = copy(connections = connections.adding(connection))

    /** A socket is gone or closing: its session, if it has one, is detached since [now] and stays resumable. */
    fun disconnect(
        connection: ConnectionId,
        now: Instant,
    ): NodeState =
        copy(connections = connections.removing(connection)).let { state ->
            state.sessionOn(connection)?.let { session -> state.put(session.detach(now)) } ?: state
        }

    /**
     * The node now reads and registers as [claimed]. A node that still holds a slot loses it first, as [slotLost]
     * says, so no session of the old epoch stays on.
     */
    fun slotClaimed(claimed: NodeRef): Transition =
        (if (node == null) Transition(this) else slotLost()).andThen { state -> Transition(state.copy(node = claimed)) }

    /**
     * IDENTIFY on [connection] by [userId]: a new session [sessionId] whose READY is frame 1. While no session of the
     * user here has its route entry, the new one waits for it: the effect asks for the entry, frames are numbered and
     * buffered but not sent, and [routeWritten] sends them once the entry is written. Otherwise READY is sent at once.
     */
    fun identify(
        sessionId: SessionId,
        userId: Snowflake,
        connection: ConnectionId,
    ): Either<IdentifyRefused, Transition> =
        either {
            val node = ensureNotNull(node) { IdentifyRefused.NoSlot }
            ensure(connection in connections) { IdentifyRefused.ConnectionGone }
            val ready = ReadyDto(sessionId.value, settings.resumeUrl, userId)
            val (session, frame) =
                Session
                    .open(sessionId, userId, connection, settings.replayBufferSize)
                    .deliver(DispatchTypes.READY, ProtocolJson.encodeToString(ReadyDto.serializer(), ready))
            val opened = put(session)
            if (routed(userId)) {
                Transition(opened, listOf(Effect.Send(connection, frame.text())))
            } else {
                Transition(
                    opened.copy(awaitingRoute = opened.awaitingRoute.adding(sessionId)),
                    listOf(Effect.AddRoute(userId, node, sessionId)),
                )
            }
        }

    /**
     * The route entry session [sessionId] waits for is [written], or Redis did not confirm it. Once it is written, the
     * session sends what it holds from frame 1 on, READY and whatever arrived while it waited, and the answer is its
     * id. A session whose entry was not written, whose socket went away meanwhile, or whose buffer no longer holds
     * READY is dropped, which also removes the entry if it was the user's last session here. A session that is no
     * longer here was dropped with the slot.
     */
    fun routeWritten(
        sessionId: SessionId,
        written: Boolean,
    ): RouteOutcome {
        val session =
            sessions[sessionId]?.takeIf { sessionId in awaitingRoute }
                ?: return RouteOutcome(Transition(this), IdentifyRefused.ConnectionGone.left())
        val settled = copy(awaitingRoute = awaitingRoute.removing(sessionId))
        val connection = session.connection
        return when {
            !written -> {
                RouteOutcome(settled.drop(sessionId), IdentifyRefused.Unrouted.left())
            }

            connection == null -> {
                RouteOutcome(settled.drop(sessionId), IdentifyRefused.ConnectionGone.left())
            }

            else -> {
                session.resume(0).fold(
                    ifLeft = { RouteOutcome(settled.drop(sessionId), IdentifyRefused.FellBehind.left()) },
                    ifRight = { frames ->
                        RouteOutcome(Transition(settled, frames.map { frame -> Effect.Send(connection, frame.text()) }), sessionId.right())
                    },
                )
            }
        }
    }

    /**
     * RESUME on [connection] by [userId] of session [sessionId] after frame [seq], at [now]: the frames after [seq] in
     * order, then RESUMED with the next sequence number. A session still attached to another socket moves here, and
     * that socket is closed. A session still waiting for its route entry has not been given to anyone yet.
     */
    fun resume(
        connection: ConnectionId,
        userId: Snowflake,
        sessionId: SessionId,
        seq: Long,
        now: Instant,
    ): Either<InvalidSession, Transition> =
        either {
            ensure(connection in connections) { InvalidSession.ConnectionGone }
            val session = ensureNotNull(sessions[sessionId]) { InvalidSession.Unknown }
            ensure(sessionId !in awaitingRoute) { InvalidSession.Unknown }
            ensure(session.userId == userId) { InvalidSession.OtherUser }
            ensure(!session.expired(now, settings.resumeWindow)) { InvalidSession.Expired }
            val replay = session.resume(seq).mapLeft(InvalidSession::Gap).bind()
            val (resumed, marker) = session.attach(connection).deliver(DispatchTypes.RESUMED, RESUMED_JSON)
            val previous = session.connection?.takeIf { it != connection }
            Transition(
                put(resumed),
                listOfNotNull(previous?.let { Effect.Close(it, CloseReason.Moved) }) +
                    (replay + marker).map { frame -> Effect.Send(connection, frame.text()) },
            )
        }

    /**
     * An inbox record: every local session of its users gets it with its own next sequence number, attached or not;
     * attached ones are sent it, unless they still wait for their route entry. A repeated event id is dropped, and a
     * record that is not for users is left alone.
     */
    fun deliver(delivery: InboxDelivery): Either<Undelivered, Transition> =
        either {
            val recipients = ensureNotNull(delivery.recipients as? Recipients.Users) { Undelivered.NotForUsers }
            ensure(delivery.eventId !in recentIds) { Undelivered.Duplicate }
            val delivered =
                recipients.userIds
                    .distinct()
                    .flatMap(::sessionsOf)
                    .mapNotNull(sessions::get)
                    .map { session -> session.deliver(delivery.type, delivery.json) }
            Transition(
                delivered.fold(copy(recentIds = recentIds.remember(delivery.eventId))) { state, (session, _) -> state.put(session) },
                delivered.mapNotNull { (session, frame) ->
                    session.connection?.takeIf { session.id !in awaitingRoute }?.let { Effect.Send(it, frame.text()) }
                },
            )
        }

    /** [connection] fell too far behind: it is closed with 4008 and its session detached at [now], still resumable. */
    fun overflow(
        connection: ConnectionId,
        now: Instant,
    ): Transition = Transition(disconnect(connection, now), listOf(Effect.Close(connection, CloseReason.Protocol(CloseCode.RATE_LIMITED))))

    /** Removes the sessions detached for the resume window or longer at [now]. */
    fun sweep(now: Instant): Transition =
        sessions.values
            .filter { it.expired(now, settings.resumeWindow) }
            .fold(Transition(this)) { transition, session -> transition.andThen { it.drop(session.id) } }

    /** Removes session [sessionId], and the route entry if it was its user's last session here. */
    fun drop(sessionId: SessionId): Transition {
        val session = sessions[sessionId] ?: return Transition(this)
        val remaining = sessionsOf(session.userId).removing(sessionId)
        val connection = session.connection?.takeIf { sessionsByConnection[it] == sessionId }
        val state =
            copy(
                sessions = sessions.removing(sessionId),
                sessionsByUser =
                    if (remaining.isEmpty()) {
                        sessionsByUser.removing(
                            session.userId,
                        )
                    } else {
                        sessionsByUser.putting(session.userId, remaining)
                    },
                sessionsByConnection = connection?.let(sessionsByConnection::removing) ?: sessionsByConnection,
                awaitingRoute = awaitingRoute.removing(sessionId),
            )
        return Transition(state, listOfNotNull(node?.takeIf { remaining.isEmpty() }?.let { Effect.RemoveRoute(session.userId, it) }))
    }

    /**
     * The slot lease is gone: every socket gets RECONNECT and is closed, and every session is dropped. The route
     * entries of the old epoch stay in Redis: fanout drops them as stale, so the node does not wait on Redis for them.
     * The node holds no slot until it claims one again.
     */
    fun slotLost(): Transition =
        Transition(
            copy(
                node = null,
                sessions = persistentHashMapOf(),
                sessionsByUser = persistentHashMapOf(),
                sessionsByConnection = persistentHashMapOf(),
                awaitingRoute = persistentHashSetOf(),
            ),
            connections.flatMap {
                listOf(
                    Effect.Send(it, GatewayCodec.reconnect()),
                    Effect.Close(it, CloseReason.Restarting),
                )
            },
        )

    /** This state with [session] stored and the indexes following its socket. */
    private fun put(session: Session): NodeState {
        val previous = sessions[session.id]?.connection?.takeIf { sessionsByConnection[it] == session.id }
        val unlinked = previous?.let(sessionsByConnection::removing) ?: sessionsByConnection
        return copy(
            sessions = sessions.putting(session.id, session),
            sessionsByUser = sessionsByUser.putting(session.userId, sessionsOf(session.userId).adding(session.id)),
            sessionsByConnection = session.connection?.let { unlinked.putting(it, session.id) } ?: unlinked,
        )
    }

    private companion object {
        // RESUMED carries no data.
        const val RESUMED_JSON = "null"
    }
}
