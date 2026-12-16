package org.voidchat.fanout

import org.voidchat.common.redis.NodeRef

/**
 * The members of a route set, sorted: the [live] nodes to deliver to, the [stale] entries to remove, and the
 * [unroutable] nodes, which hold their slot but have no inbox partition, so are neither delivered to nor removed.
 */
data class RouteMembers(
    val live: Set<NodeRef>,
    val stale: Set<String>,
    val unroutable: Set<NodeRef> = emptySet(),
)

/** The slots whose leases decide whether [members] are live: the slots of the members that parse, each once. */
fun slotsOf(members: Set<String>): Set<Int> = members.mapNotNull { member -> NodeRef.parse(member).getOrNull()?.slot }.toSet()

/**
 * Sorts a route set's [members] by [slotValues], the value of `gw:slot:{slot}` for each of their slots (null, or
 * absent, when the key does not exist), and by [partitions], the number of gateway inbox partitions.
 *
 * A member whose slot holds its epoch in decimal belongs to the node that claimed the slot under that epoch and holds
 * it still. It is live when its slot is below [partitions], and unroutable otherwise: the inbox has no partition for
 * that slot (its node was configured with more partitions than the topic has), and a write to it would wait for one
 * until it failed. Every other member is stale: the slot was claimed again (another epoch), its lease ran out (no
 * key), or the member does not parse.
 */
fun liveAndStale(
    members: Set<String>,
    slotValues: Map<Int, String?>,
    partitions: Int,
): RouteMembers {
    val checked = members.associateWith { member -> heldNode(member, slotValues) }
    val (routable, unroutable) = checked.values.filterNotNull().partition { node -> node.slot < partitions }
    return RouteMembers(
        live = routable.toSet(),
        stale = checked.filterValues { it == null }.keys,
        unroutable = unroutable.toSet(),
    )
}

/** The node of [member] if its slot holds its epoch, otherwise null. */
private fun heldNode(
    member: String,
    slotValues: Map<Int, String?>,
): NodeRef? = NodeRef.parse(member).getOrNull()?.takeIf { node -> slotValues[node.slot] == node.epoch.toString() }
