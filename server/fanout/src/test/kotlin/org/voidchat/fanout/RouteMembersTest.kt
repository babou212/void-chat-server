package org.voidchat.fanout

import org.voidchat.common.redis.NodeRef
import kotlin.test.Test
import kotlin.test.assertEquals

class RouteMembersTest {
    @Test
    fun `a member is live when its slot holds its epoch`() {
        assertEquals(RouteMembers(live = setOf(NodeRef(3, 7)), stale = emptySet()), liveAndStale(setOf("3:7"), mapOf(3 to "7"), PARTITIONS))
    }

    @Test
    fun `a member is stale when its slot holds another epoch`() {
        assertEquals(RouteMembers(live = emptySet(), stale = setOf("3:7")), liveAndStale(setOf("3:7"), mapOf(3 to "8"), PARTITIONS))
    }

    @Test
    fun `a member is stale when its slot has no lease`() {
        assertEquals(RouteMembers(live = emptySet(), stale = setOf("3:7")), liveAndStale(setOf("3:7"), mapOf(3 to null), PARTITIONS))
        assertEquals(RouteMembers(live = emptySet(), stale = setOf("3:7")), liveAndStale(setOf("3:7"), emptyMap(), PARTITIONS))
    }

    @Test
    fun `a member that does not parse is stale`() {
        val members = setOf("garbage", "3", "3:x", "-1:7", "3:7:1", "")

        assertEquals(RouteMembers(live = emptySet(), stale = members), liveAndStale(members, mapOf(3 to "7"), PARTITIONS))
    }

    @Test
    fun `only an exact decimal epoch makes a member live`() {
        assertEquals(RouteMembers(live = emptySet(), stale = setOf("3:7")), liveAndStale(setOf("3:7"), mapOf(3 to "07"), PARTITIONS))
        assertEquals(RouteMembers(live = emptySet(), stale = setOf("3:7")), liveAndStale(setOf("3:7"), mapOf(3 to " 7"), PARTITIONS))
    }

    @Test
    fun `a member that holds a slot with no inbox partition is unroutable, neither live nor stale`() {
        assertEquals(
            RouteMembers(live = emptySet(), stale = emptySet(), unroutable = setOf(NodeRef(PARTITIONS, 7))),
            liveAndStale(setOf("$PARTITIONS:7"), mapOf(PARTITIONS to "7"), PARTITIONS),
        )
        assertEquals(
            RouteMembers(live = setOf(NodeRef(PARTITIONS - 1, 7)), stale = emptySet()),
            liveAndStale(setOf("${PARTITIONS - 1}:7"), mapOf(PARTITIONS - 1 to "7"), PARTITIONS),
            "The last slot has a partition",
        )
    }

    @Test
    fun `a member beyond the inbox partitions whose slot it no longer holds is stale`() {
        assertEquals(
            RouteMembers(live = emptySet(), stale = setOf("200:7", "201:1")),
            liveAndStale(setOf("200:7", "201:1"), mapOf(200 to "8"), PARTITIONS),
        )
    }

    @Test
    fun `a set with live and stale members is sorted member by member`() {
        val slots = mapOf(1 to "4", 2 to "9", 5 to null)

        val sorted = liveAndStale(setOf("1:4", "2:4", "2:9", "5:1", "nope"), slots, PARTITIONS)

        assertEquals(RouteMembers(live = setOf(NodeRef(1, 4), NodeRef(2, 9)), stale = setOf("2:4", "5:1", "nope")), sorted)
    }

    @Test
    fun `the slots to look up are those of the members that parse, each once`() {
        assertEquals(setOf(1, 2), slotsOf(setOf("1:4", "2:4", "2:9", "nope", "x:1")))
        assertEquals(emptySet(), slotsOf(emptySet()))
    }

    private companion object {
        const val PARTITIONS = 128
    }
}
