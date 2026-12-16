package org.voidchat.gateway

import io.lettuce.core.api.StatefulRedisConnection
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.test.web.server.LocalServerPort
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.voidchat.common.redis.Redis
import org.voidchat.common.redis.RedisRole
import org.voidchat.common.redis.RegistryKeys
import org.voidchat.common.testing.eventually
import org.voidchat.gateway.node.GatewayNode
import org.voidchat.gateway.session.Link
import org.voidchat.gateway.session.SessionId
import org.voidchat.protocol.Snowflake
import kotlin.test.assertNotNull
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.seconds

/** AC5: detached sessions expire after the resume window (2 s here), and the route entry goes with the user's last one. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class ExpiryTest
    @Autowired
    constructor(
        @param:LocalServerPort private val port: Int,
        private val node: GatewayNode,
        @param:Redis(RedisRole.STATE) private val redis: StatefulRedisConnection<String, String>,
    ) {
        @Test
        fun `with two sessions of one user, the route member stays until the second one expires`() =
            runBlocking<Unit> {
                val userId = newUserId()
                val route = RegistryKeys.userRoute(Snowflake(userId))
                val member = assertNotNull(node.current()).member()
                val first = connectClient(port)
                val second = connectClient(port)
                val firstSession = SessionId(first.identify(tokenFor(userId)).sessionId)
                val secondSession = SessionId(second.identify(tokenFor(userId)).sessionId)
                assertTrue(member in redis.sync().smembers(route))

                first.drop()
                assertTrue(eventually(EXPIRY) { firstSession !in node.state().sessions }, "The first session expires")
                assertTrue(member in redis.sync().smembers(route), "The second session keeps the route member")

                second.drop()
                assertTrue(eventually(EXPIRY) { node.state().sessions[secondSession]?.link is Link.Detached })
                assertTrue(member in redis.sync().smembers(route), "A detached session that has not expired keeps it too")
                assertTrue(eventually(EXPIRY) { member !in redis.sync().smembers(route) }, "The member goes with the last session")
                assertTrue(node.state().sessionsOf(Snowflake(userId)).isEmpty())
            }

        companion object {
            private val EXPIRY = 30.seconds

            @DynamicPropertySource
            @JvmStatic
            fun infra(registry: DynamicPropertyRegistry) = registerGateway(registry, mapOf("voidchat.gateway.resume-window" to "2s"))
        }
    }
