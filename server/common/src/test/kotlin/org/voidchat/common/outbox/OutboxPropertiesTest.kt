package org.voidchat.common.outbox

import org.springframework.boot.context.properties.bind.Binder
import org.springframework.boot.context.properties.source.MapConfigurationPropertySource
import java.time.Duration
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

class OutboxPropertiesTest {
    private fun bind(properties: Map<String, String>): OutboxProperties =
        Binder(MapConfigurationPropertySource(properties)).bindOrCreate("voidchat.outbox", OutboxProperties::class.java)

    @Test
    fun `by default the relay is on, with batches of 500 rows, a poll every second and 10 s per query, bound or built`() {
        val defaults =
            OutboxProperties(
                enabled = true,
                batchSize = 500,
                pollInterval = Duration.ofSeconds(1),
                queryTimeout = Duration.ofSeconds(10),
            )

        assertEquals(defaults, bind(emptyMap()))
        assertEquals(defaults, OutboxProperties())
    }

    @Test
    fun `settings bind from voidchat outbox`() {
        val bound =
            bind(
                mapOf(
                    "voidchat.outbox.enabled" to "false",
                    "voidchat.outbox.batch-size" to "50",
                    "voidchat.outbox.poll-interval" to "250ms",
                    "voidchat.outbox.query-timeout" to "3s",
                ),
            )

        assertEquals(
            OutboxProperties(enabled = false, batchSize = 50, pollInterval = Duration.ofMillis(250), queryTimeout = Duration.ofSeconds(3)),
            bound,
        )
    }

    @Test
    fun `a batch size, poll interval or query timeout that is not positive is refused`() {
        assertFailsWith<IllegalArgumentException> { OutboxProperties(batchSize = 0) }
        assertFailsWith<IllegalArgumentException> { OutboxProperties(pollInterval = Duration.ZERO) }
        assertFailsWith<IllegalArgumentException> { OutboxProperties(queryTimeout = Duration.ofSeconds(-1)) }
    }
}
