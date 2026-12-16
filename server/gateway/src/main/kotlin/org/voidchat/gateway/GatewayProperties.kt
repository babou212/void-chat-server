package org.voidchat.gateway

import org.springframework.boot.context.properties.ConfigurationProperties
import java.time.Duration

/**
 * Settings of a gateway node, under `voidchat.gateway`.
 *
 * @property publicUrl the address clients reach this node at, returned in READY as `resume_url`: RESUME goes back to
 * the node that holds the session.
 * @property inboxPartitions the partitions of `gateway.inbox`, which are also the slots a node can lease.
 * @property leaseTtl how long a slot lease lasts without renewal.
 * @property leaseRenew how often the lease is renewed; also the longest a single Redis call may take.
 * @property heartbeatInterval how often clients must heartbeat, sent in HELLO. A connection that stays silent for 1.5
 * intervals is closed with 4009.
 * @property resumeWindow how long a session outlives its dropped socket, waiting for RESUME.
 * @property replayBufferSize how many of a session's last frames are kept for RESUME.
 * @property outboundQueueLimit how many frames may wait for a slow client before the socket is closed with 4008. It
 * must exceed [replayBufferSize], so a full replay plus RESUMED fits.
 * @property recentEventIds how many delivered event ids the node remembers to drop repeated inbox records.
 * @property writeTimeout how long a write to a socket may stay unfinished before the connection is cut, so a client
 * that stops reading cannot hold its socket open; also how long a closing socket gets to take its last frames.
 */
@ConfigurationProperties("voidchat.gateway")
data class GatewayProperties(
    val publicUrl: String = "ws://localhost:8090/gateway",
    val inboxPartitions: Int = 128,
    val leaseTtl: Duration = Duration.ofSeconds(15),
    val leaseRenew: Duration = Duration.ofSeconds(5),
    val heartbeatInterval: Duration = Duration.ofMillis(41_250),
    val resumeWindow: Duration = Duration.ofSeconds(90),
    val replayBufferSize: Int = 512,
    val outboundQueueLimit: Int = 1000,
    val recentEventIds: Int = 65_536,
    val writeTimeout: Duration = Duration.ofSeconds(30),
) {
    init {
        require(publicUrl.isNotBlank()) { "voidchat.gateway.public-url must be set" }
        require(inboxPartitions > 0) { "voidchat.gateway.inbox-partitions must be positive, was $inboxPartitions" }
        require(leaseRenew.isPositive && leaseRenew < leaseTtl) {
            "voidchat.gateway.lease-renew must be positive and below lease-ttl ($leaseTtl), was $leaseRenew"
        }
        require(heartbeatInterval.isPositive) { "voidchat.gateway.heartbeat-interval must be positive, was $heartbeatInterval" }
        require(resumeWindow.isPositive) { "voidchat.gateway.resume-window must be positive, was $resumeWindow" }
        require(replayBufferSize > 0) { "voidchat.gateway.replay-buffer-size must be positive, was $replayBufferSize" }
        require(outboundQueueLimit > replayBufferSize) {
            "voidchat.gateway.outbound-queue-limit must exceed replay-buffer-size ($replayBufferSize), was $outboundQueueLimit"
        }
        require(recentEventIds > 0) { "voidchat.gateway.recent-event-ids must be positive, was $recentEventIds" }
        require(writeTimeout.isPositive) { "voidchat.gateway.write-timeout must be positive, was $writeTimeout" }
    }
}
