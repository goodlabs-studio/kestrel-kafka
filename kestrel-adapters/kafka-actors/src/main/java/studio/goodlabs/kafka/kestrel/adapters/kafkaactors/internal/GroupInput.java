// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.kafkaactors.internal;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.common.TopicPartition;

/**
 * The consuming half of a consume-transform-produce session: one group consumer whose single consumed record is staged into the
 * producer's transaction. Everything is driven synchronously by the one action thread that owns the session, so there is no
 * state to race: the consumer is polled only inside {@link #consume} and the position is staged only inside {@link #stage}.
 *
 * <p>A consumed record is the client's own claim of what it read. The committed offset, the output and the transaction outcome
 * are judged by the independent witnesses, never by this object.
 */
final class GroupInput implements AutoCloseable {
    /** One poll never waits longer than this, so a deadline is observed promptly; it bounds a wait, it never infers behaviour. */
    private static final Duration POLL_SLICE = Duration.ofMillis(200);

    private final Consumer<byte[], byte[]> consumer;
    private TopicPartition consumed;
    private long nextOffset = -1;
    private boolean staged;

    GroupInput(Consumer<byte[], byte[]> consumer) { this.consumer = Objects.requireNonNull(consumer); }

    boolean holdsRecord() { return consumed != null; }

    /** Poll until one record arrives within {@code budget}; it must carry the expected value, or the session fails explicitly. */
    ConsumerRecord<byte[], byte[]> consume(String expected, KafkaActorSession.Deadline budget) throws Exception {
        return consumeOne(expected, budget);
    }

    /** Poll until one record arrives within {@code budget} and consume it; what it carries is the definition's statement, and a second record in the same poll is refused. */
    ConsumerRecord<byte[], byte[]> consume(KafkaActorSession.Deadline budget) throws Exception {
        return consumeOne(null, budget);
    }

    private ConsumerRecord<byte[], byte[]> consumeOne(String expected, KafkaActorSession.Deadline budget) throws Exception {
        require(consumed == null, "a record is already staged in this transaction");
        while (true) {
            var records = consumer.poll(budget.remaining().compareTo(POLL_SLICE) < 0 ? budget.remaining() : POLL_SLICE);
            var iterator = records.iterator();
            if (!iterator.hasNext()) continue;
            var record = iterator.next();
            require(!iterator.hasNext(), "more than one record was delivered to a single-record transaction");
            if (expected != null) {
                var value = record.value() == null ? null : new String(record.value(), StandardCharsets.UTF_8);
                require(expected.equals(value), "the consumed record differs from the expected input");
            }
            consumed = new TopicPartition(record.topic(), record.partition());
            nextOffset = record.offset() + 1;
            return record;
        }
    }

    /**
     * Stage the consumed position in the open transaction, once. A retried commit calls this again, so it is idempotent after it has
     * succeeded; a failed attempt may be repeated, which is the documented use after a retriable error.
     */
    void stage(Producer<byte[], byte[]> producer) {
        if (consumed == null || staged) return;
        producer.sendOffsetsToTransaction(Map.of(consumed, new OffsetAndMetadata(nextOffset)), consumer.groupMetadata());
        staged = true;
    }

    /** The transaction ended. Whatever it did not commit is read again, which is what a processor that aborted does. */
    void ended(boolean committed) {
        if (!committed && consumed != null) consumer.seek(consumed, nextOffset - 1);
        consumed = null;
        nextOffset = -1;
        staged = false;
    }

    @Override public void close() {
        boolean interrupted = Thread.interrupted();
        try { consumer.close(Duration.ofSeconds(2)); } finally { if (interrupted) Thread.currentThread().interrupt(); }
    }

    private static void require(boolean condition, String message) { if (!condition) throw new IllegalStateException(message); }
}
