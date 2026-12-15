package org.voidchat.common.redis

import arrow.core.Either
import arrow.core.raise.either
import arrow.core.raise.ensure
import arrow.core.raise.ensureNotNull

/**
 * A gateway node as the routing registry records it: the inbox [slot] it leased and the [epoch] of that claim.
 * Every claim gets a new epoch, so entries left by an earlier holder of the slot can be told apart and dropped.
 * A negative slot or epoch is a bug in the caller, so it throws [IllegalArgumentException].
 */
data class NodeRef(
    val slot: Int,
    val epoch: Long,
) {
    init {
        require(slot >= 0) { "slot must not be negative, was $slot" }
        require(epoch >= 0) { "epoch must not be negative, was $epoch" }
    }

    /** The text form stored in the registry's sets: slot and epoch in decimal, as in `2:7`. */
    fun member(): String = "$slot$SEPARATOR$epoch"

    companion object {
        private const val SEPARATOR = ':'

        /** Reads the text form [member] writes; anything else is a [NodeRefError]. */
        fun parse(text: String): Either<NodeRefError, NodeRef> =
            either {
                val parts = text.split(SEPARATOR)
                ensure(parts.size == 2) { NodeRefError.NotSlotAndEpoch(text) }
                val slot = ensureNotNull(parts[0].digitsOrNull()?.toIntOrNull()) { NodeRefError.InvalidSlot(text) }
                val epoch = ensureNotNull(parts[1].digitsOrNull()?.toLongOrNull()) { NodeRefError.InvalidEpoch(text) }
                NodeRef(slot, epoch)
            }
    }
}

/** Why a registry entry is not a [NodeRef]. */
sealed interface NodeRefError {
    val text: String

    /** Not two parts separated by one colon. */
    data class NotSlotAndEpoch(
        override val text: String,
    ) : NodeRefError

    /** The slot is not a decimal number that fits an Int. */
    data class InvalidSlot(
        override val text: String,
    ) : NodeRefError

    /** The epoch is not a decimal number that fits a Long. */
    data class InvalidEpoch(
        override val text: String,
    ) : NodeRefError
}

/** [this] if it is one or more decimal digits (no sign, no spaces), otherwise null. */
private fun String.digitsOrNull(): String? = takeIf { it.isNotEmpty() && it.all { char -> char in '0'..'9' } }
