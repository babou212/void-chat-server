package org.voidchat.gateway

import io.lettuce.core.api.StatefulRedisConnection
import io.micrometer.core.instrument.MeterRegistry
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.long
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.web.server.LocalServerPort
import org.voidchat.common.redis.Redis
import org.voidchat.common.redis.RedisRole
import org.voidchat.common.redis.RegistryKeys
import org.voidchat.gateway.node.GatewayNode
import org.voidchat.protocol.Snowflake
import org.voidchat.protocol.gateway.Op
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertTrue

/** AC1: HELLO, READY, and what Redis shows for the node and the user. */
class IdentifyTest
    @Autowired
    constructor(
        @param:LocalServerPort private val port: Int,
        private val node: GatewayNode,
        private val properties: GatewayProperties,
        @param:Redis(RedisRole.STATE) private val redis: StatefulRedisConnection<String, String>,
        private val meters: MeterRegistry,
    ) : GatewayIntegrationTest() {
        @Test
        fun `HELLO carries the heartbeat interval, READY the session, resume address and user, and Redis the route and lease`() =
            runBlocking<Unit> {
                val userId = newUserId()
                connectClient(port).use { client ->
                    val hello = client.nextFrame()
                    assertEquals(Op.HELLO.code, hello.op)
                    assertEquals(
                        properties.heartbeatInterval.toMillis(),
                        hello.d.jsonObject
                            .getValue("heartbeat_interval")
                            .jsonPrimitive.long,
                    )

                    val ready = client.identify(tokenFor(userId))
                    assertTrue(Regex("[0-9a-f]{32}").matches(ready.sessionId), ready.sessionId)
                    assertEquals(properties.publicUrl, ready.resumeUrl)
                    assertEquals(Snowflake(userId), ready.userId)
                    assertEquals(1L, client.lastSeq, "READY is frame 1")

                    val held = assertNotNull(node.current())
                    assertTrue(held.member() in redis.sync().smembers(RegistryKeys.userRoute(Snowflake(userId))))
                    assertEquals(held.epoch.toString(), redis.sync().get(RegistryKeys.gatewaySlot(held.slot)))
                    assertTrue(meters.get("voidchat.gateway.sessions").gauge().value() >= 1)
                    assertTrue(meters.get("voidchat.gateway.connections").gauge().value() >= 1)
                }
            }
    }
