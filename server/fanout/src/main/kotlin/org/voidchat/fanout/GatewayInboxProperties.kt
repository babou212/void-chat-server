package org.voidchat.fanout

import org.springframework.boot.context.properties.ConfigurationProperties

/**
 * The gateway inbox, under `voidchat.gateway`: [inboxPartitions] partitions, one per gateway slot. gateway reads the
 * same setting, and both declare the topic with it.
 */
@ConfigurationProperties("voidchat.gateway")
data class GatewayInboxProperties(
    val inboxPartitions: Int = DEFAULT_INBOX_PARTITIONS,
) {
    companion object {
        /** The spec's count: 128 slots, so up to 128 gateway nodes. */
        const val DEFAULT_INBOX_PARTITIONS = 128
    }
}
