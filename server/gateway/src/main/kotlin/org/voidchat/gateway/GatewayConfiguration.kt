package org.voidchat.gateway

import io.lettuce.core.api.StatefulRedisConnection
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.composite.CompositeMeterRegistry
import io.micrometer.observation.ObservationRegistry
import io.netty.handler.timeout.WriteTimeoutHandler
import org.apache.kafka.clients.admin.NewTopic
import org.springframework.beans.factory.ObjectProvider
import org.springframework.boot.context.properties.EnableConfigurationProperties
import org.springframework.boot.health.contributor.Health
import org.springframework.boot.health.contributor.HealthIndicator
import org.springframework.boot.kafka.autoconfigure.KafkaConfigBuilder
import org.springframework.boot.kafka.autoconfigure.KafkaConnectionDetails
import org.springframework.boot.kafka.autoconfigure.KafkaProperties
import org.springframework.boot.reactor.netty.NettyServerCustomizer
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.kafka.core.KafkaAdmin
import org.springframework.security.config.Customizer
import org.springframework.security.config.web.server.ServerHttpSecurity
import org.springframework.security.oauth2.jwt.ReactiveJwtDecoder
import org.springframework.web.reactive.HandlerMapping
import org.springframework.web.reactive.config.WebFluxConfigurer
import org.springframework.web.reactive.handler.SimpleUrlHandlerMapping
import org.springframework.web.reactive.socket.server.WebSocketService
import org.springframework.web.reactive.socket.server.upgrade.ReactorNettyRequestUpgradeStrategy
import org.voidchat.common.events.Topics
import org.voidchat.common.events.gatewayInboxTopic
import org.voidchat.common.redis.LeaseTelemetry
import org.voidchat.common.redis.NodeRef
import org.voidchat.common.redis.Redis
import org.voidchat.common.redis.RedisLeases
import org.voidchat.common.redis.RedisRole
import org.voidchat.gateway.connection.Authenticator
import org.voidchat.gateway.connection.GatewayWebSocketHandler
import org.voidchat.gateway.connection.GatewayWebSocketService
import org.voidchat.gateway.node.GatewayNode
import org.voidchat.gateway.node.GatewayRegistry
import org.voidchat.gateway.node.InboxReader
import org.voidchat.gateway.node.NodeSettings
import org.voidchat.gateway.node.ReaderStatus
import org.voidchat.gateway.node.SlotHolder
import org.voidchat.gateway.node.SlotLease
import java.security.SecureRandom
import java.time.Clock
import java.time.Duration
import java.util.concurrent.TimeUnit
import kotlin.time.toKotlinDuration
import kotlin.time.Duration as KotlinDuration

/** The gateway node and its WebSocket endpoint at [GATEWAY_PATH]. */
@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(GatewayProperties::class)
class GatewayConfiguration {
    /** fanout declares the topic too, so neither has to start first. */
    @Bean
    fun gatewayInbox(properties: GatewayProperties): NewTopic = gatewayInboxTopic(properties.inboxPartitions)

    /** The handshake carries no token: it arrives in IDENTIFY. Every other route keeps the chassis's rules. */
    @Bean
    fun gatewayRoute(): Customizer<ServerHttpSecurity> =
        Customizer { http -> http.authorizeExchange { exchanges -> exchanges.pathMatchers(GATEWAY_PATH).permitAll() } }

    @Bean
    fun gatewayTelemetry(
        meters: ObjectProvider<MeterRegistry>,
        observations: ObjectProvider<ObservationRegistry>,
    ): GatewayTelemetry =
        GatewayTelemetry(
            meters.getIfUnique {
                CompositeMeterRegistry()
            },
            observations.getIfUnique { ObservationRegistry.NOOP },
        )

    @Bean
    fun gatewayRegistry(
        @Redis(RedisRole.STATE) connection: StatefulRedisConnection<String, String>,
        properties: GatewayProperties,
    ): GatewayRegistry = GatewayRegistry(connection, properties.leaseRenew.toKotlinDuration())

    @Bean
    fun gatewayNode(
        properties: GatewayProperties,
        registry: GatewayRegistry,
        telemetry: GatewayTelemetry,
        clock: ObjectProvider<Clock>,
    ): GatewayNode =
        GatewayNode(
            settings =
                NodeSettings(
                    resumeUrl = properties.publicUrl,
                    replayBufferSize = properties.replayBufferSize,
                    resumeWindow = properties.resumeWindow,
                    recentEventIds = properties.recentEventIds,
                ),
            registry = registry,
            telemetry = telemetry,
            clock = clock.getIfAvailable { Clock.systemUTC() },
            random = SecureRandom(),
            sweepEvery = sweepInterval(properties.resumeWindow).toKotlinDuration(),
        ).also { node -> telemetry.watch(sessions = { node.state().sessions.size }, connections = { node.state().connections.size }) }

    /** The reader checks at start that `gateway.inbox`, which [KafkaAdmin] has declared by then, has a partition per slot. */
    @Bean
    fun inboxReader(
        kafkaProperties: KafkaProperties,
        kafkaConnectionDetails: ObjectProvider<KafkaConnectionDetails>,
        admin: KafkaAdmin,
        node: GatewayNode,
        properties: GatewayProperties,
        telemetry: GatewayTelemetry,
    ): InboxReader =
        InboxReader(
            consumerConfig =
                KafkaConfigBuilder
                    .of(kafkaProperties)
                    .consumer()
                    .withConnectionDetails(kafkaConnectionDetails.getIfAvailable())
                    .build(),
            deliver = node::deliver,
            telemetry = telemetry,
            settings =
                announceTimeout(properties).let { timeout ->
                    InboxReader.Settings(slots = properties.inboxPartitions, assignTimeout = timeout, positionTimeout = timeout / 2)
                },
            topicPartitions = {
                admin
                    .describeTopics(Topics.GATEWAY_INBOX)
                    .getValue(Topics.GATEWAY_INBOX)
                    .partitions()
                    .size
            },
        )

    /** The inbox reader on the health endpoint, as `gatewayInbox`: up while it reads the node's partition. */
    @Bean
    fun gatewayInboxHealthIndicator(reader: InboxReader): HealthIndicator = HealthIndicator { inboxHealth(reader.status()) }

    @Bean
    fun slotLease(
        leases: RedisLeases,
        registry: GatewayRegistry,
        node: GatewayNode,
        reader: InboxReader,
        properties: GatewayProperties,
        telemetry: ObjectProvider<LeaseTelemetry>,
    ): SlotLease =
        SlotLease(
            leases = leases,
            registry = registry,
            holder = NodeSlots(node, reader),
            settings =
                SlotLease.Settings(
                    slots = properties.inboxPartitions,
                    ttl = properties.leaseTtl.toKotlinDuration(),
                    renewEvery = properties.leaseRenew.toKotlinDuration(),
                    announceTimeout = announceTimeout(properties),
                ),
            telemetry = telemetry.getIfAvailable { LeaseTelemetry.NONE },
        )

    @Bean
    fun gatewayWebSocketHandler(
        node: GatewayNode,
        decoder: ReactiveJwtDecoder,
        properties: GatewayProperties,
        telemetry: GatewayTelemetry,
    ): GatewayWebSocketHandler =
        GatewayWebSocketHandler(
            node = node,
            authenticator = Authenticator(decoder),
            settings =
                GatewayWebSocketHandler.Settings(
                    heartbeatInterval = properties.heartbeatInterval.toKotlinDuration(),
                    outboundQueueLimit = properties.outboundQueueLimit,
                    closeGrace = properties.writeTimeout.toKotlinDuration(),
                ),
            telemetry = telemetry,
        )

    /**
     * Cuts a connection whose writes have not finished within the write timeout. A client that stops reading fills
     * its socket; the outbound queue then overflows and the session is detached, but the close frame queues behind
     * the unread frames too, and only this frees the socket.
     */
    @Bean
    fun gatewayWriteTimeout(properties: GatewayProperties): NettyServerCustomizer =
        NettyServerCustomizer { server ->
            server.doOnChannelInit { _, channel, _ ->
                channel.pipeline().addFirst(
                    WRITE_TIMEOUT_HANDLER,
                    WriteTimeoutHandler(properties.writeTimeout.toMillis(), TimeUnit.MILLISECONDS),
                )
            }
        }

    /** Ahead of the annotated controllers, which the actuator endpoints use. */
    @Bean
    fun gatewayHandlerMapping(handler: GatewayWebSocketHandler): HandlerMapping =
        SimpleUrlHandlerMapping(mapOf(GATEWAY_PATH to handler), -1)

    /** The handshake refuses requests from browsers ([org.voidchat.gateway.connection.checkHandshake]). */
    @Bean
    fun gatewayWebSocketService(): WebFluxConfigurer =
        object : WebFluxConfigurer {
            override fun getWebSocketService(): WebSocketService = GatewayWebSocketService(ReactorNettyRequestUpgradeStrategy())
        }

    companion object {
        /** Where clients open the WebSocket. */
        const val GATEWAY_PATH = "/gateway"

        private const val WRITE_TIMEOUT_HANDLER = "voidchat.gateway.writeTimeout"
    }
}

/**
 * Points [reader] at a newly claimed slot before [node] accepts sessions there; on a loss, the reverse. The node serves
 * its slot while the reader reads it.
 */
private class NodeSlots(
    private val node: GatewayNode,
    private val reader: InboxReader,
) : SlotHolder {
    override suspend fun claimed(slot: NodeRef) {
        reader.assign(slot)
        node.slotClaimed(slot)
    }

    override suspend fun lost() {
        node.slotLost()
        reader.assign(null)
    }

    override fun serving(): Boolean = reader.reading()
}

/**
 * How long a node may take to start serving a slot it claimed: the lease's time to live less one renewal interval,
 * which leaves time to renew the lease before it runs out. The inbox reader gets half of it to find its partition's end.
 */
fun announceTimeout(properties: GatewayProperties): KotlinDuration = (properties.leaseTtl - properties.leaseRenew).toKotlinDuration()

/** The inbox reader's [status] as health: up while it reads its slot's partition, down otherwise, with why. */
fun inboxHealth(status: ReaderStatus): Health =
    when (status) {
        is ReaderStatus.Reading ->
            Health
                .up()
                .withDetail(SLOT, status.slot.slot)
                .withDetail(EPOCH, status.slot.epoch)
                .build()
        ReaderStatus.Idle -> Health.down().withDetail(REASON, "the node holds no slot").build()
        is ReaderStatus.Skipped ->
            Health
                .down()
                .withDetail(REASON, SKIPPED)
                .withDetail(SLOT, status.slot.slot)
                .build()
        is ReaderStatus.Down -> Health.down().withDetail(REASON, status.reason).build()
    }

private const val SLOT = "slot"
private const val EPOCH = "epoch"
private const val REASON = "reason"
private const val SKIPPED = "records were skipped; the node is claiming a new slot"

/** How often expired sessions are looked for: a quarter of the resume window, at most every 5 seconds. */
fun sweepInterval(resumeWindow: Duration): Duration = minOf(resumeWindow.dividedBy(SWEEPS_PER_WINDOW), MAX_SWEEP_INTERVAL)

private const val SWEEPS_PER_WINDOW = 4L
private val MAX_SWEEP_INTERVAL: Duration = Duration.ofSeconds(5)
