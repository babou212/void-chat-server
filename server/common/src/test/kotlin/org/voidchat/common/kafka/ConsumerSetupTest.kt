package org.voidchat.common.kafka

import arrow.core.left
import arrow.core.right
import com.google.protobuf.InvalidProtocolBufferException
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.common.serialization.ByteArrayDeserializer
import org.apache.kafka.common.serialization.ByteArraySerializer
import org.springframework.util.backoff.BackOffExecution
import org.voidchat.common.events.EventHeaders
import org.voidchat.common.events.HeaderError
import org.voidchat.proto.canary.v1.CanaryEvent
import java.time.Duration
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertSame

class ConsumerSetupTest {
    @Test
    fun `the consumer group is the application name, which must be set and fit in a topic name`() {
        assertEquals("search".right(), consumerGroup("search"))
        assertEquals(ConsumerSetupError.MissingApplicationName.left(), consumerGroup(null))
        assertEquals(ConsumerSetupError.MissingApplicationName.left(), consumerGroup(" "))
        assertEquals(ConsumerSetupError.InvalidApplicationName("my service").left(), consumerGroup("my service"))
    }

    @Test
    fun `two handlers may not read one topic`() {
        val first = handler("a")
        val second = handler("b")

        assertEquals(listOf(first, second).right(), distinctTopics(listOf(first, second)))
        assertEquals(ConsumerSetupError.DuplicateTopics(setOf("a")).left(), distinctTopics(listOf(first, second, handler("a"))))
    }

    @Test
    fun `the dead-letter topic is the topic, the consumer and dlq`() {
        assertEquals("message.events.search.dlq", deadLetterTopic("message.events", "search"))
    }

    @Test
    fun `consumers read bytes in the service's group, commit through the container, and start from the beginning by default`() {
        val base =
            mapOf<String, Any>(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG to "kafka:9092",
                ConsumerConfig.GROUP_ID_CONFIG to "something-else",
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG to true,
            )
        val expected =
            mapOf<String, Any>(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG to "kafka:9092",
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG to "earliest",
                ConsumerConfig.GROUP_ID_CONFIG to "search",
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG to false,
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG to ByteArrayDeserializer::class.java,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG to ByteArrayDeserializer::class.java,
            )

        assertEquals(expected, eventConsumerConfig(base, "search"))
        assertEquals(
            "latest",
            eventConsumerConfig(
                base + (ConsumerConfig.AUTO_OFFSET_RESET_CONFIG to "latest"),
                "search",
            )[ConsumerConfig.AUTO_OFFSET_RESET_CONFIG],
        )
    }

    @Test
    fun `dead letters are published with full acknowledgement, idempotently, as bytes`() {
        val config =
            deadLetterProducerConfig(
                mapOf(
                    ProducerConfig.ACKS_CONFIG to "1",
                    ProducerConfig.BOOTSTRAP_SERVERS_CONFIG to "kafka:9092",
                ),
            )

        assertEquals(
            mapOf<String, Any>(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG to "kafka:9092",
                ProducerConfig.ACKS_CONFIG to "all",
                ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG to true,
                ProducerConfig.LINGER_MS_CONFIG to 0,
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG to ByteArraySerializer::class.java,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG to ByteArraySerializer::class.java,
            ),
            config,
        )
    }

    @Test
    fun `the retry backoff grows to its maximum and never gives up`() {
        val retry = ConsumerProperties.Retry(Duration.ofMillis(100), 2.0, Duration.ofSeconds(1))
        val execution = retryBackOff(retry).start()

        val intervals = generateSequence { execution.nextBackOff() }.take(10_000).toList()

        assertEquals(listOf(100L, 200, 400, 800, 1000, 1000), intervals.take(6))
        assertEquals(emptyList(), intervals.filter { it == BackOffExecution.STOP })
    }

    @Test
    fun `retry settings that make no sense are refused`() {
        assertFailsWith<IllegalArgumentException> { ConsumerProperties.Retry(Duration.ZERO, 2.0, Duration.ofSeconds(1)) }
        assertFailsWith<IllegalArgumentException> { ConsumerProperties.Retry(Duration.ofSeconds(2), 2.0, Duration.ofSeconds(1)) }
        assertFailsWith<IllegalArgumentException> { ConsumerProperties(concurrency = 0) }
    }

    @Test
    fun `a reason becomes the exception whose class and message go into the dead letter's headers`() {
        val cause = InvalidProtocolBufferException("truncated")
        val undecodable = DecodeFailure.BadValue(cause).toException()
        val rejected = Rejected("unknown guild").toException()
        val missing = DecodeFailure.BadHeader(HeaderError.Missing(EventHeaders.EVENT_ID)).toException()

        assertEquals(UndecodableRecordException::class, undecodable::class)
        assertEquals("The value is not the topic's message: truncated", undecodable.message)
        assertSame(cause, undecodable.cause)
        assertEquals(RejectedRecordException::class, rejected::class)
        assertEquals("Rejected: unknown guild", rejected.message)
        assertEquals("Missing header event-id", missing.message)
    }

    private fun handler(topic: String): EventHandler<CanaryEvent> = EventHandler(topic, CanaryEvent.parser()) { Unit.right() }
}
