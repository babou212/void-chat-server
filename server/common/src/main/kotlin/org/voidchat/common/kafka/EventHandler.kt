package org.voidchat.common.kafka

import arrow.core.Either
import arrow.core.raise.either
import com.google.protobuf.Parser

/**
 * How a service consumes one topic. Declare it as a bean; the chassis ([EventConsumersAutoConfiguration]) gives it a
 * listener container of its own in the consumer group named by `spring.application.name`, one handler per topic.
 *
 * For every record, in partition order, the chassis decodes the topic's wrapper message with [parser] and calls
 * [handle] on the container's consumer thread, and commits the record's offset only once [handle] has returned:
 *
 * - [handle] returns Right: the event is applied (or was before); the next record follows.
 * - [handle] returns [Rejected], or the record cannot be decoded: the record goes to the dead-letter topic
 *   `<topic>.<consumer>.dlq` with why in its headers, and the next record follows.
 * - [handle] throws: a transient failure (I/O, a timeout). The same record is delivered again after a backoff,
 *   without limit, and nothing after it on that partition is handled before it succeeds.
 *
 * A record can be delivered more than once (a retry, a crash before the offset was committed, a rebalance), so
 * [handle] must tolerate duplicates: apply the effect in `ProcessedEvents.once`, or as a version-compare upsert
 * (`versionedUpsert`) when the event carries a version.
 */
class EventHandler<T>(
    val topic: String,
    val parser: Parser<T>,
    val handle: suspend (ConsumedEvent<T>) -> Either<Rejected, Unit>,
) {
    /** Decodes [record] and hands the event to [handle]: Right when applied, Left with why it goes to the dead letters. */
    suspend fun consume(record: EventRecord): Either<DeadLetterReason, Unit> = either { handle(decodeEvent(record, parser).bind()).bind() }
}
