package org.voidchat.gateway.node

import arrow.core.Either
import arrow.core.getOrElse
import arrow.core.left
import arrow.core.right
import kotlinx.collections.immutable.PersistentMap
import kotlinx.collections.immutable.minus
import kotlinx.collections.immutable.persistentHashMapOf
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineName
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.channels.ClosedSendChannelException
import kotlinx.coroutines.channels.ReceiveChannel
import kotlinx.coroutines.delay
import kotlinx.coroutines.job
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.selects.select
import org.slf4j.LoggerFactory
import org.springframework.context.SmartLifecycle
import org.voidchat.common.redis.NodeRef
import org.voidchat.gateway.GatewayTelemetry
import org.voidchat.gateway.connection.Ending
import org.voidchat.gateway.connection.Offer
import org.voidchat.gateway.connection.OutboundQueue
import org.voidchat.gateway.session.ConnectionId
import org.voidchat.gateway.session.SESSION_ID_BYTES
import org.voidchat.gateway.session.SessionId
import org.voidchat.gateway.session.sessionIdOf
import org.voidchat.protocol.Snowflake
import java.time.Clock
import java.util.Random
import java.util.concurrent.atomic.AtomicReference
import kotlin.time.Duration

/**
 * The gateway node: one coroutine, the actor, owns the [NodeState] and handles [NodeCommand]s one at a time, from
 * sockets, the inbox reader, the slot lease, the sweeper and the registry writer. Each command is a pure transition;
 * the actor then runs its effects in order: frames and closes go to the sockets' [OutboundQueue]s, route changes to
 * the registry writer. The actor never waits on Redis or on a socket.
 *
 * Slot changes have a queue of their own, unbounded so none is ever refused, which the actor reads before the other
 * one: a busy inbox cannot hold back a slot loss. Every other command goes on a bounded queue, whose senders wait
 * while it is full.
 *
 * The registry writer is a second coroutine. It makes the route changes one at a time, in the order the actor asked
 * for them, so an entry removed and added again ends up added. A user's first session here waits for its route entry:
 * [NodeCommand.RouteWritten] then sends READY, or drops the session, and [identify] answers only then.
 *
 * The state lives in the actor's loop; after each command it is published for [state], so metrics and tests can read
 * it. Every start begins from an empty [NodeState], and [stop] fails whatever was still asked of the node. Session ids
 * come from [random], 16 bytes each.
 */
class GatewayNode(
    private val settings: NodeSettings,
    private val registry: GatewayRegistry,
    private val telemetry: GatewayTelemetry,
    private val clock: Clock,
    private val random: Random,
    private val sweepEvery: Duration,
) : SmartLifecycle {
    private val published = AtomicReference(Actor.empty(settings))
    private val running = AtomicReference<Run?>(null)

    /** The state after the last command handled. */
    fun state(): NodeState = published.get().state

    /** The slot and epoch the node reads and registers under, or null while it holds none or is not ready yet. */
    fun current(): NodeRef? = state().node

    suspend fun connected(
        connection: ConnectionId,
        output: OutboundQueue,
    ) = tell(NodeCommand.Connected(connection, output))

    suspend fun disconnected(connection: ConnectionId) = tell(NodeCommand.Disconnected(connection))

    /** A new session for [userId] on [connection], once READY is queued; or why there is none. */
    suspend fun identify(
        connection: ConnectionId,
        userId: Snowflake,
    ): Either<IdentifyRefused, SessionId> = ask { reply -> NodeCommand.Identify(connection, userId, reply) }

    /** Session [sessionId] moved to [connection] with its frames after [seq] and RESUMED queued; or why not. */
    suspend fun resume(
        connection: ConnectionId,
        userId: Snowflake,
        sessionId: SessionId,
        seq: Long,
    ): Either<InvalidSession, SessionId> = ask { reply -> NodeCommand.Resume(connection, userId, sessionId, seq, reply) }

    suspend fun deliver(delivery: InboxDelivery) = tell(NodeCommand.Deliver(delivery))

    /** Returns once the node accepts sessions as [node], having given up any slot it still held. */
    suspend fun slotClaimed(node: NodeRef) = askFirst { reply -> NodeCommand.SlotClaimed(node, reply) }

    /**
     * Returns once every socket has been told to reconnect and every session dropped. The command is queued at once;
     * a caller that stops waiting leaves it queued, and the node carries it out before any later slot change.
     */
    suspend fun slotLost() = askFirst { reply -> NodeCommand.SlotLost(reply) }

    override fun start() {
        val queues = Queues()
        val first = Actor.empty(settings)
        published.set(first)
        val scope = CoroutineScope(Dispatchers.Default + SupervisorJob() + CoroutineName("gateway-node"))
        scope.launch { act(queues, first) }
        scope.launch { writeRoutes(queues) }
        scope.launch { sweep(queues) }
        running.set(Run(scope.coroutineContext.job, queues))
    }

    override fun stop() {
        running.getAndSet(null)?.let { run ->
            runBlocking { run.job.cancelAndJoin() }
            val stopped = IllegalStateException(NOT_RUNNING)
            run.queues.close().forEach { command -> (command as? NodeCommand.Asking<*>)?.reply?.completeExceptionally(stopped) }
            published
                .get()
                .waiting.values
                .forEach { reply -> reply.completeExceptionally(stopped) }
        }
    }

    override fun isRunning(): Boolean = running.get() != null

    /** Before the inbox reader and the slot lease, which talk to it, and stopped after them. */
    override fun getPhase(): Int = PHASE

    /** The actor: takes a slot change if one waits, else any other command, and publishes the state after each. */
    private tailrec suspend fun act(
        queues: Queues,
        actor: Actor,
    ) {
        val command =
            select<NodeCommand> {
                queues.slots.onReceive { it }
                queues.commands.onReceive { it }
            }
        val next =
            Either
                .catch { handle(queues, actor, command) }
                .getOrElse { failure ->
                    log.error("The gateway node failed to handle {}", command, failure)
                    (command as? NodeCommand.Asking<*>)?.reply?.completeExceptionally(failure)
                    actor
                }
        published.set(next)
        act(queues, next)
    }

    /** The registry writer: makes the route changes the actor asked for, in order, and reports each added entry back. */
    private tailrec suspend fun writeRoutes(queues: Queues) {
        when (val change = queues.routes.receive()) {
            is Effect.AddRoute -> {
                val written =
                    registry
                        .addRoute(change.userId, change.node)
                        .onLeft { unavailable ->
                            log.warn("Could not add {} to user {}'s route set: {}", change.node.member(), change.userId, unavailable)
                        }.isRight()
                queues.commands.send(NodeCommand.RouteWritten(change.sessionId, written))
            }

            is Effect.RemoveRoute -> {
                registry
                    .removeRoute(change.userId, change.node)
                    .onLeft { unavailable ->
                        log.warn(
                            "Could not remove {} from user {}'s route set; their records reach this node and are ignored: {}",
                            change.node.member(),
                            change.userId,
                            unavailable,
                        )
                    }
            }
        }
        writeRoutes(queues)
    }

    private tailrec suspend fun sweep(queues: Queues) {
        delay(sweepEvery)
        queues.commands.send(NodeCommand.Sweep)
        sweep(queues)
    }

    private fun handle(
        queues: Queues,
        actor: Actor,
        command: NodeCommand,
    ): Actor =
        when (command) {
            is NodeCommand.Connected -> {
                actor.copy(
                    state = actor.state.connect(command.connection),
                    outputs = actor.outputs.putting(command.connection, command.output),
                )
            }

            is NodeCommand.Disconnected -> {
                actor.copy(
                    state = actor.state.disconnect(command.connection, clock.instant()),
                    outputs = actor.outputs.removing(command.connection),
                )
            }

            is NodeCommand.Identify -> {
                identify(queues, actor, command)
            }

            is NodeCommand.RouteWritten -> {
                routeWritten(queues, actor, command)
            }

            is NodeCommand.Resume -> {
                resume(queues, actor, command)
            }

            is NodeCommand.Deliver -> {
                deliver(queues, actor, command.delivery)
            }

            NodeCommand.Sweep -> {
                sweep(queues, actor)
            }

            is NodeCommand.SlotClaimed -> {
                log.info("Gateway node is slot {} at epoch {}", command.node.slot, command.node.epoch)
                apply(queues, actor, actor.state.slotClaimed(command.node)).also { command.reply.complete(Unit) }
            }

            is NodeCommand.SlotLost -> {
                log.info("Gateway node gave up its slot; telling {} sockets to reconnect", actor.state.connections.size)
                apply(queues, actor, actor.state.slotLost()).also { command.reply.complete(Unit) }
            }
        }

    /** A new session: answered at once when READY is queued, or kept waiting for [NodeCommand.RouteWritten]. */
    private fun identify(
        queues: Queues,
        actor: Actor,
        command: NodeCommand.Identify,
    ): Actor {
        val sessionId = sessionIdOf(ByteArray(SESSION_ID_BYTES).also(random::nextBytes))
        return actor.state.identify(sessionId, command.userId, command.connection).fold(
            ifLeft = { refused ->
                log.debug("Refused IDENTIFY on connection {}: {}", command.connection, refused)
                command.reply.complete(refused.left())
                actor
            },
            ifRight = { transition ->
                val applied = apply(queues, actor, transition)
                if (sessionId in applied.state.awaitingRoute) {
                    applied.copy(waiting = applied.waiting.putting(sessionId, command.reply))
                } else {
                    applied.also { command.reply.complete(sessionId.right()) }
                }
            },
        )
    }

    /** The end of a waiting IDENTIFY: its frames are queued before it is answered, so READY comes first. */
    private fun routeWritten(
        queues: Queues,
        actor: Actor,
        command: NodeCommand.RouteWritten,
    ): Actor {
        val outcome = actor.state.routeWritten(command.sessionId, command.written)
        outcome.answer.onLeft { refused -> log.debug("Dropped session {} before READY: {}", command.sessionId, refused) }
        val reply = actor.waiting[command.sessionId]
        return apply(queues, actor.copy(waiting = actor.waiting.removing(command.sessionId)), outcome.transition)
            .also { reply?.complete(outcome.answer) }
    }

    private fun resume(
        queues: Queues,
        actor: Actor,
        command: NodeCommand.Resume,
    ): Actor =
        actor.state.resume(command.connection, command.userId, command.sessionId, command.seq, clock.instant()).fold(
            ifLeft = { invalid ->
                log.debug("Refused RESUME of session {} on connection {}: {}", command.sessionId, command.connection, invalid)
                command.reply.complete(invalid.left())
                actor
            },
            ifRight = { transition ->
                apply(queues, actor, transition).also { command.reply.complete(command.sessionId.right()) }
            },
        )

    private fun deliver(
        queues: Queues,
        actor: Actor,
        delivery: InboxDelivery,
    ): Actor {
        val delivered = actor.state.deliver(delivery)
        return telemetry.deliver(delivered.outcome(), delivery.traceParent) {
            delivered.fold(ifLeft = { actor }, ifRight = { transition -> apply(queues, actor, transition) })
        }
    }

    private fun sweep(
        queues: Queues,
        actor: Actor,
    ): Actor =
        telemetry.sweep {
            val swept = actor.state.sweep(clock.instant())
            telemetry.swept(
                sessions = actor.state.sessions.size - swept.state.sessions.size,
                routes = swept.effects.count { it is Effect.RemoveRoute },
            )
            apply(queues, actor, swept)
        }

    /**
     * Runs [transition]'s effects in order and keeps its state. A socket whose queue overflowed is then closed with
     * 4008 and its session detached. IDENTIFYs whose session went away while it waited for its route entry, with the
     * slot or by expiry, are answered.
     */
    private fun apply(
        queues: Queues,
        actor: Actor,
        transition: Transition,
    ): Actor {
        val overflowed = perform(queues, actor.outputs, transition.effects)
        val now = clock.instant()
        val dropped = overflowed.fold(Transition(transition.state)) { next, connection -> next.andThen { it.overflow(connection, now) } }
        perform(queues, actor.outputs, dropped.effects)
        return settle(actor.copy(state = dropped.state))
    }

    /** Answers the waiting IDENTIFYs whose session no longer waits for its route entry because it was dropped. */
    private fun settle(actor: Actor): Actor {
        val gone = actor.waiting.filterKeys { it !in actor.state.awaitingRoute }
        gone.values.forEach { reply -> reply.complete(IdentifyRefused.ConnectionGone.left()) }
        return actor.copy(waiting = actor.waiting - gone.keys)
    }

    /** Runs [effects] in order; the sockets whose queue overflowed, which get no more frames. */
    private fun perform(
        queues: Queues,
        outputs: PersistentMap<ConnectionId, OutboundQueue>,
        effects: List<Effect>,
    ): Set<ConnectionId> = effects.fold(emptySet()) { overflowed, effect -> perform(queues, outputs, effect, overflowed) }

    private fun perform(
        queues: Queues,
        outputs: PersistentMap<ConnectionId, OutboundQueue>,
        effect: Effect,
        overflowed: Set<ConnectionId>,
    ): Set<ConnectionId> =
        when (effect) {
            is Effect.Send -> {
                send(outputs, effect, overflowed)
            }

            is Effect.Close -> {
                overflowed.also { outputs[effect.connection]?.close(Ending.Close(effect.reason)) }
            }

            is Effect.Route -> {
                // The queue is unbounded: it refuses a change only once the node has stopped, when nothing is written any more.
                overflowed.also { queues.routes.trySend(effect) }
            }
        }

    private fun send(
        outputs: PersistentMap<ConnectionId, OutboundQueue>,
        effect: Effect.Send,
        overflowed: Set<ConnectionId>,
    ): Set<ConnectionId> =
        if (effect.connection in overflowed) {
            overflowed
        } else {
            when (outputs[effect.connection]?.offer(effect.frame)) {
                Offer.ACCEPTED -> overflowed.also { telemetry.frameDelivered() }
                Offer.FULL -> overflowed + effect.connection
                Offer.CLOSED, null -> overflowed
            }
        }

    /** Hands [command] to the actor, waiting while its queue is full. A node that has stopped drops it. */
    private suspend fun tell(command: NodeCommand) {
        val queues = running.get()?.queues ?: return
        Either
            .catchOrThrow<ClosedSendChannelException, Unit> { queues.commands.send(command) }
            .onLeft { log.debug("Dropped {}: the gateway node has stopped", command) }
    }

    /** Hands [command] to the actor and waits for its reply. Throws once the node has stopped. */
    private suspend fun <A> ask(command: (CompletableDeferred<A>) -> NodeCommand): A {
        val reply = CompletableDeferred<A>()
        checkNotNull(running.get()) { NOT_RUNNING }.queues.commands.send(command(reply))
        return reply.await()
    }

    /** Queues slot change [command] ahead of every other command, without waiting, then waits for its reply. */
    private suspend fun askFirst(command: (CompletableDeferred<Unit>) -> NodeCommand.Slot) {
        val reply = CompletableDeferred<Unit>()
        checkNotNull(running.get()) { NOT_RUNNING }
            .queues.slots
            .trySend(command(reply))
            .getOrThrow()
        reply.await()
    }

    /** The actor's state: the node's, the queue of each open socket, and the IDENTIFYs waiting for their route entry. */
    private data class Actor(
        val state: NodeState,
        val outputs: PersistentMap<ConnectionId, OutboundQueue>,
        val waiting: PersistentMap<SessionId, CompletableDeferred<Either<IdentifyRefused, SessionId>>>,
    ) {
        companion object {
            fun empty(settings: NodeSettings): Actor = Actor(NodeState(settings), persistentHashMapOf(), persistentHashMapOf())
        }
    }

    /** The queues of one run of the node: slot changes, read first; every other command; route changes for the registry writer. */
    private class Queues {
        val slots = Channel<NodeCommand.Slot>(Channel.UNLIMITED)
        val commands = Channel<NodeCommand>(COMMAND_BUFFER)
        val routes = Channel<Effect.Route>(Channel.UNLIMITED)

        /** Closes every queue; the commands nobody took. */
        fun close(): List<NodeCommand> {
            slots.close()
            commands.close()
            routes.close()
            return (drain(slots) + drain(commands)).toList()
        }

        private fun <A> drain(queue: ReceiveChannel<A>): Sequence<A> = generateSequence { queue.tryReceive().getOrNull() }
    }

    /** One run of the node: its coroutines and their queues. */
    private data class Run(
        val job: Job,
        val queues: Queues,
    )

    companion object {
        /** Lifecycle phase: before the inbox reader and the slot lease, and well before the web server. */
        const val PHASE: Int = SmartLifecycle.DEFAULT_PHASE - 8192

        // Commands waiting for the actor, slot changes aside; senders, the inbox reader among them, wait when it is full.
        private const val COMMAND_BUFFER = 4096
        private const val NOT_RUNNING = "The gateway node is not running"
        private val log = LoggerFactory.getLogger(GatewayNode::class.java)
    }
}
