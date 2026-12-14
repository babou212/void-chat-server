package org.voidchat.common.testing

import org.junit.jupiter.api.Test
import java.util.UUID
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class WhilePausedTest {
    @Test
    fun `a produce call does not complete while Kafka is paused, and succeeds after`() {
        val topic = "paused-${UUID.randomUUID()}"
        KafkaProbe().use { probe ->
            probe.createTopic(topic)
            // Warm up, so the send below has metadata and does not block in send() itself.
            probe.send(topic, "before".encodeToByteArray()).get(10, TimeUnit.SECONDS)

            val stuck =
                whilePaused(TestInfra.kafka) {
                    val pending = probe.send(topic, "during".encodeToByteArray())
                    assertFailsWith<TimeoutException> { pending.get(3, TimeUnit.SECONDS) }
                    assertFalse(pending.isDone)
                    pending
                }

            // Once resumed, the stuck call goes through, and so does the same call made again.
            stuck.get(30, TimeUnit.SECONDS)
            probe.send(topic, "during".encodeToByteArray()).get(10, TimeUnit.SECONDS)
            assertTrue(stuck.isDone && !stuck.isCompletedExceptionally)
        }
    }
}
