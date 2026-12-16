package org.voidchat.gateway.node

import arrow.core.getOrElse
import arrow.core.left
import arrow.core.right
import org.junit.jupiter.api.Test
import org.voidchat.common.redis.NodeRef
import org.voidchat.gateway.connection.CloseReason
import org.voidchat.gateway.session.ConnectionId
import org.voidchat.gateway.session.Link
import org.voidchat.gateway.session.ReplayGap
import org.voidchat.gateway.session.SessionId
import org.voidchat.protocol.ProtocolJson
import org.voidchat.protocol.Snowflake
import org.voidchat.protocol.gateway.CloseCode
import org.voidchat.protocol.gateway.DispatchTypes
import org.voidchat.protocol.gateway.GatewayCodec
import org.voidchat.protocol.gateway.ReadyDto
import java.time.Duration
import java.time.Instant
import java.util.UUID
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertSame
import kotlin.test.assertTrue
import kotlin.test.fail

class NodeStateTest {
    private val settings =
        NodeSettings("ws://node-a/gateway", replayBufferSize = 4, resumeWindow = Duration.ofSeconds(90), recentEventIds = 3)
    private val node = NodeRef(slot = 5, epoch = 42)
    private val now = Instant.parse("2026-12-15T12:00:00Z")
    private val alice = Snowflake(1)
    private val bob = Snowflake(2)
    private val c1 = ConnectionId(1)
    private val c2 = ConnectionId(2)
    private val c3 = ConnectionId(3)
    private val s1 = SessionId("1".repeat(32))
    private val s2 = SessionId("2".repeat(32))
    private val s3 = SessionId("3".repeat(32))

    private val ready: NodeState =
        NodeState(settings)
            .slotClaimed(node)
            .state
            .connect(c1)
            .connect(c2)
            .connect(c3)

    private fun NodeState.opened(
        sessionId: SessionId,
        userId: Snowflake,
        connection: ConnectionId,
    ): Transition = identify(sessionId, userId, connection).getOrElse { fail("IDENTIFY refused: $it") }

    /** IDENTIFY, and the route entry written if the session waits for it. */
    private fun NodeState.identified(
        sessionId: SessionId,
        userId: Snowflake,
        connection: ConnectionId,
    ): NodeState =
        opened(sessionId, userId, connection).state.let { state ->
            if (sessionId in state.awaitingRoute) state.routeWritten(sessionId, written = true).transition.state else state
        }

    private fun forUsers(
        users: List<Snowflake>,
        json: String = "{\"n\":1}",
        eventId: UUID = UUID.randomUUID(),
    ) = InboxDelivery(eventId, "TEST_EVENT", json, Recipients.Users(users))

    private fun NodeState.delivered(delivery: InboxDelivery): NodeState = deliver(delivery).getOrElse { fail("Not delivered: $it") }.state

    private fun readyFrame(
        sessionId: SessionId,
        userId: Snowflake,
    ) = GatewayCodec.dispatch(
        1,
        DispatchTypes.READY,
        ProtocolJson.encodeToString(ReadyDto.serializer(), ReadyDto(sessionId.value, settings.resumeUrl, userId)),
    )

    @Test
    fun `the first session of a user asks for the route entry, and sends READY as frame 1 once it is written`() {
        val opened = ready.opened(s1, alice, c1)

        assertEquals(listOf(Effect.AddRoute(alice, node, s1)), opened.effects, "Nothing is sent before the entry is written")
        assertEquals(setOf(s1), opened.state.awaitingRoute)
        assertEquals(setOf(s1), opened.state.sessionsOf(alice))
        assertEquals(s1, opened.state.sessionOn(c1)?.id)
        assertEquals(
            1L,
            opened.state.sessions
                .getValue(s1)
                .lastSeq,
        )

        val written = opened.state.routeWritten(s1, written = true)

        assertEquals(s1.right(), written.answer)
        assertEquals(listOf(Effect.Send(c1, readyFrame(s1, alice))), written.transition.effects)
        assertTrue(
            written.transition.state.awaitingRoute
                .isEmpty(),
        )
        assertTrue(written.transition.state.routed(alice))
    }

    @Test
    fun `records delivered while a session waits for its route entry are numbered and buffered, and follow READY`() {
        val opened = ready.opened(s1, alice, c1).state
        val delivery = forUsers(listOf(alice))

        val waiting = opened.deliver(delivery).getOrElse { fail("Not delivered: $it") }
        assertEquals(emptyList(), waiting.effects, "A session waiting for its route entry is sent nothing")

        val written = waiting.state.routeWritten(s1, written = true)
        assertEquals(
            listOf(Effect.Send(c1, readyFrame(s1, alice)), Effect.Send(c1, GatewayCodec.dispatch(2, "TEST_EVENT", delivery.json))),
            written.transition.effects,
        )
    }

    @Test
    fun `a second IDENTIFY while the first session still waits asks for the entry again, and both wait`() {
        val both = ready.opened(s1, alice, c1).state.opened(s2, alice, c2)

        assertEquals(listOf(Effect.AddRoute(alice, node, s2)), both.effects)
        assertEquals(setOf(s1, s2), both.state.awaitingRoute)
        assertFalse(both.state.routed(alice))
    }

    @Test
    fun `a route entry Redis did not confirm drops the session and removes the entry, in case it was written`() {
        val written = ready.opened(s1, alice, c1).state.routeWritten(s1, written = false)

        assertEquals(IdentifyRefused.Unrouted.left(), written.answer)
        assertEquals(listOf(Effect.RemoveRoute(alice, node)), written.transition.effects)
        assertTrue(
            written.transition.state.sessions
                .isEmpty(),
        )
        assertTrue(
            written.transition.state.awaitingRoute
                .isEmpty(),
        )
        assertNull(written.transition.state.sessionOn(c1))
    }

    @Test
    fun `a failed entry leaves another waiting session of the user alone`() {
        val both =
            ready
                .opened(s1, alice, c1)
                .state
                .opened(s2, alice, c2)
                .state

        val failed = both.routeWritten(s1, written = false)
        assertEquals(emptyList(), failed.transition.effects, "The other session's entry is still on its way")

        val second = failed.transition.state.routeWritten(s2, written = true)
        assertEquals(s2.right(), second.answer)
        assertEquals(setOf(s2), second.transition.state.sessionsOf(alice))
    }

    @Test
    fun `a session whose socket closed while it waited is dropped once its entry is written`() {
        val gone = ready.opened(s1, alice, c1).state.disconnect(c1, now)

        val written = gone.routeWritten(s1, written = true)

        assertEquals(IdentifyRefused.ConnectionGone.left(), written.answer)
        assertEquals(listOf(Effect.RemoveRoute(alice, node)), written.transition.effects)
        assertTrue(
            written.transition.state.sessions
                .isEmpty(),
        )
    }

    @Test
    fun `a session that fell behind while it waited is dropped, since READY is no longer in its buffer`() {
        val behind =
            (1..settings.replayBufferSize).fold(
                ready.opened(s1, alice, c1).state,
            ) { state, _ -> state.delivered(forUsers(listOf(alice))) }

        val written = behind.routeWritten(s1, written = true)

        assertEquals(IdentifyRefused.FellBehind.left(), written.answer)
        assertEquals(listOf(Effect.RemoveRoute(alice, node)), written.transition.effects)
        assertTrue(
            written.transition.state.sessions
                .isEmpty(),
        )
    }

    @Test
    fun `an entry written for a session the slot loss dropped changes nothing`() {
        val lost =
            ready
                .opened(s1, alice, c1)
                .state
                .slotLost()
                .state

        val written = lost.routeWritten(s1, written = true)

        assertEquals(IdentifyRefused.ConnectionGone.left(), written.answer)
        assertEquals(Transition(lost), written.transition)
    }

    @Test
    fun `a session waiting for its route entry cannot be resumed`() {
        val waiting = ready.opened(s1, alice, c1).state

        assertEquals(InvalidSession.Unknown.left(), waiting.resume(c2, alice, s1, seq = 0, now = now))
    }

    @Test
    fun `a second session of the same user only sends READY`() {
        val transition = ready.identified(s1, alice, c1).identify(s2, alice, c2).getOrElse { fail("IDENTIFY refused: $it") }

        assertEquals(listOf(Effect.Send(c2, readyFrame(s2, alice))), transition.effects)
        assertEquals(setOf(s1, s2), transition.state.sessionsOf(alice))
    }

    @Test
    fun `IDENTIFY is refused while the node holds no slot, or once the socket is gone`() {
        assertEquals(IdentifyRefused.NoSlot.left(), NodeState(settings).connect(c1).identify(s1, alice, c1))
        assertEquals(IdentifyRefused.ConnectionGone.left(), ready.disconnect(c1, now).identify(s1, alice, c1))
    }

    @Test
    fun `the route entry is removed with the last session of the user, not before`() {
        val both = ready.identified(s1, alice, c1).identified(s2, alice, c2)

        val first = both.drop(s1)
        assertEquals(emptyList(), first.effects)
        assertEquals(setOf(s2), first.state.sessionsOf(alice))

        val last = first.state.drop(s2)
        assertEquals(listOf(Effect.RemoveRoute(alice, node)), last.effects)
        assertTrue(last.state.sessionsOf(alice).isEmpty())
        assertFalse(alice in last.state.sessionsByUser)
        assertNull(last.state.sessionOn(c2))
    }

    @Test
    fun `dropping a session that is not there changes nothing`() {
        assertEquals(Transition(ready), ready.drop(s1))
    }

    @Test
    fun `a closed socket detaches its session, which stays`() {
        val state = ready.identified(s1, alice, c1).disconnect(c1, now)

        assertEquals(Link.Detached(now), state.sessions.getValue(s1).link)
        assertFalse(c1 in state.connections)
        assertNull(state.sessionOn(c1))
    }

    @Test
    fun `sweeping removes sessions detached for the resume window, and the route entry with the last one`() {
        val state =
            ready
                .identified(s1, alice, c1)
                .identified(s2, alice, c2)
                .identified(s3, bob, c3)
                .disconnect(c1, now)
                .disconnect(c3, now.plusSeconds(60))

        val early = state.sweep(now.plus(settings.resumeWindow).minusMillis(1))
        assertEquals(Transition(state), early, "Nothing has expired yet")

        val swept = state.sweep(now.plus(settings.resumeWindow))
        assertEquals(emptyList(), swept.effects, "Alice keeps her attached session")
        assertEquals(setOf(s2, s3), swept.state.sessions.keys)

        val later = swept.state.sweep(now.plusSeconds(60).plus(settings.resumeWindow))
        assertEquals(listOf(Effect.RemoveRoute(bob, node)), later.effects)
        assertEquals(setOf(s2), later.state.sessions.keys)
    }

    @Test
    fun `an inbox record for a user reaches each of their sessions with its own next sequence number`() {
        val state = ready.identified(s1, alice, c1).identified(s2, alice, c2).identified(s3, bob, c3)
        val after = state.delivered(forUsers(listOf(alice), json = "{\"n\":0}"))
        val delivery = forUsers(listOf(alice, bob, alice))

        val transition = after.deliver(delivery).getOrElse { fail("Not delivered: $it") }

        assertEquals(
            setOf(
                Effect.Send(c1, GatewayCodec.dispatch(3, "TEST_EVENT", delivery.json)),
                Effect.Send(c2, GatewayCodec.dispatch(3, "TEST_EVENT", delivery.json)),
                Effect.Send(c3, GatewayCodec.dispatch(2, "TEST_EVENT", delivery.json)),
            ),
            transition.effects.toSet(),
        )
        assertEquals(3, transition.effects.size, "Each session once, though alice is listed twice")
        listOf(s1, s2, s3).map(transition.state.sessions::getValue).forEach { session ->
            val newest = session.resume(session.lastSeq - 1).getOrNull()?.single()
            assertSame(delivery.json, newest?.json, "Every session shares the one JSON string")
        }
    }

    @Test
    fun `a detached session numbers and buffers the record but sends nothing`() {
        val state = ready.identified(s1, alice, c1).disconnect(c1, now)

        val transition = state.deliver(forUsers(listOf(alice))).getOrElse { fail("Not delivered: $it") }

        assertEquals(emptyList(), transition.effects)
        assertEquals(
            2L,
            transition.state.sessions
                .getValue(s1)
                .lastSeq,
        )
    }

    @Test
    fun `a repeated event id is dropped, within the window of recent ids`() {
        val repeated = UUID.randomUUID()
        val state = ready.identified(s1, alice, c1).delivered(forUsers(listOf(alice), eventId = repeated))

        assertEquals(Undelivered.Duplicate.left(), state.deliver(forUsers(listOf(alice), eventId = repeated)))

        val rolledOver = (1..3).fold(state) { next, _ -> next.delivered(forUsers(listOf(alice))) }
        assertTrue(rolledOver.deliver(forUsers(listOf(alice), eventId = repeated)).isRight(), "Only the last 3 ids are remembered here")
    }

    @Test
    fun `records for users without a session here, or for a guild, change no session`() {
        val state = ready.identified(s1, alice, c1)

        val stranger = state.deliver(forUsers(listOf(bob))).getOrElse { fail("Not delivered: $it") }
        assertEquals(emptyList(), stranger.effects)
        assertEquals(state.sessions, stranger.state.sessions)

        val guild = InboxDelivery(UUID.randomUUID(), "TEST_EVENT", "{}", Recipients.Other)
        assertEquals(Undelivered.NotForUsers.left(), state.deliver(guild))
    }

    @Test
    fun `RESUME replays the frames after the sequence number, then RESUMED with the next one`() {
        val state = (1..3).fold(ready.identified(s1, alice, c1).disconnect(c1, now)) { next, _ -> next.delivered(forUsers(listOf(alice))) }

        val transition = state.resume(c2, alice, s1, seq = 1, now = now.plusSeconds(10)).getOrElse { fail("RESUME refused: $it") }

        assertEquals(
            listOf(2L, 3L, 4L).map { seq -> Effect.Send(c2, GatewayCodec.dispatch(seq, "TEST_EVENT", "{\"n\":1}")) } +
                Effect.Send(c2, GatewayCodec.dispatch(5, DispatchTypes.RESUMED, "null")),
            transition.effects,
        )
        val resumed = transition.state.sessions.getValue(s1)
        assertEquals(Link.Attached(c2), resumed.link)
        assertEquals(5L, resumed.lastSeq)
        assertEquals(s1, transition.state.sessionOn(c2)?.id)
    }

    @Test
    fun `RESUME of a session attached to another socket moves it there and closes the old one first`() {
        val state = ready.identified(s1, alice, c1)

        val transition = state.resume(c2, alice, s1, seq = 1, now = now).getOrElse { fail("RESUME refused: $it") }

        assertEquals(Effect.Close(c1, CloseReason.Moved), transition.effects.first())
        assertEquals(Effect.Send(c2, GatewayCodec.dispatch(2, DispatchTypes.RESUMED, "null")), transition.effects.last())
        assertNull(transition.state.sessionOn(c1))
        assertEquals(s1, transition.state.sessionOn(c2)?.id)

        val oldSocketCloses = transition.state.disconnect(c1, now)
        assertEquals(Link.Attached(c2), oldSocketCloses.sessions.getValue(s1).link, "The old socket going away leaves the session alone")
    }

    @Test
    fun `RESUME fails for an unknown session, another user, an expired session or a gap`() {
        val state = ready.identified(s1, alice, c1).disconnect(c1, now)
        val full = (1..5).fold(state) { next, _ -> next.delivered(forUsers(listOf(alice))) }
        val later = now.plusSeconds(10)

        assertEquals(InvalidSession.Unknown.left(), state.resume(c2, alice, s2, 1, later))
        assertEquals(InvalidSession.OtherUser.left(), state.resume(c2, bob, s1, 1, later))
        assertEquals(InvalidSession.Expired.left(), state.resume(c2, alice, s1, 1, now.plus(settings.resumeWindow)))
        assertEquals(InvalidSession.Gap(ReplayGap.Evicted(1, 3)).left(), full.resume(c2, alice, s1, 1, later))
        assertEquals(InvalidSession.Gap(ReplayGap.Ahead(7, 6)).left(), full.resume(c2, alice, s1, 7, later))
        assertEquals(InvalidSession.ConnectionGone.left(), state.disconnect(c2, now).resume(c2, alice, s1, 1, later))
    }

    @Test
    fun `a socket that fell behind is closed with 4008 and its session detached`() {
        val transition = ready.identified(s1, alice, c1).overflow(c1, now)

        assertEquals(listOf(Effect.Close(c1, CloseReason.Protocol(CloseCode.RATE_LIMITED))), transition.effects)
        assertEquals(
            Link.Detached(now),
            transition.state.sessions
                .getValue(s1)
                .link,
        )
    }

    @Test
    fun `losing the slot sends RECONNECT to every socket, closes it and drops every session, leaving the route entries to fanout`() {
        val state =
            ready
                .identified(s1, alice, c1)
                .identified(s2, alice, c2)
                .identified(s3, bob, c3)
                .disconnect(c3, now)

        val transition = state.slotLost()

        val perSocket =
            listOf(
                c1,
                c2,
            ).flatMap { listOf(Effect.Send(it, GatewayCodec.reconnect()), Effect.Close(it, CloseReason.Restarting)) }
        assertEquals(perSocket.toSet(), transition.effects.toSet())
        assertEquals(perSocket.size, transition.effects.size, "No route entry is removed: fanout drops the old epoch's as stale")
        assertNull(transition.state.node)
        assertTrue(transition.state.sessions.isEmpty())
        assertTrue(transition.state.sessionsByUser.isEmpty())
        assertTrue(transition.state.awaitingRoute.isEmpty())
        assertEquals(IdentifyRefused.NoSlot.left(), transition.state.identify(s1, alice, c1))
    }

    @Test
    fun `claiming a slot while still holding one loses the old one first`() {
        val state = ready.identified(s1, alice, c1).identified(s2, bob, c2)
        val next = NodeRef(slot = 9, epoch = 43)

        val transition = state.slotClaimed(next)

        assertEquals(state.slotLost().effects, transition.effects, "Every socket is told to reconnect")
        assertEquals(next, transition.state.node)
        assertTrue(transition.state.sessions.isEmpty(), "No session of the old epoch stays")
        assertEquals(listOf(Effect.AddRoute(alice, next, s3)), transition.state.opened(s3, alice, c3).effects, "Users are routed anew")
    }

    @Test
    fun `claiming a slot while holding none only takes it`() {
        val transition = NodeState(settings).connect(c1).slotClaimed(node)

        assertEquals(emptyList(), transition.effects)
        assertEquals(node, transition.state.node)
    }

    @Test
    fun `the outcome of an inbox record names what became of it`() {
        val state = ready.identified(s1, alice, c1)
        val repeated = forUsers(listOf(alice))

        assertEquals(InboxOutcome.DELIVERED, state.deliver(repeated).outcome())
        assertEquals(InboxOutcome.DUPLICATE, state.delivered(repeated).deliver(repeated).outcome())
        assertEquals(InboxOutcome.IGNORED, state.deliver(InboxDelivery(UUID.randomUUID(), "TEST_EVENT", "{}", Recipients.Other)).outcome())
    }
}
