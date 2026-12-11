// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.kafkaactors.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.Test;

/** The consuming half of a consume-transform-produce session, against the client library's own mocks: no clock, no sockets. */
class GroupInputTest {
    private static final TopicPartition INPUT = new TopicPartition("in", 0);

    private static MockConsumer<byte[], byte[]> consumer(String... values) {
        var consumer = new MockConsumer<byte[], byte[]>(OffsetResetStrategy.EARLIEST);
        consumer.assign(List.of(INPUT));
        consumer.updateBeginningOffsets(Map.of(INPUT, 0L));
        long offset = 0;
        for (var value : values) consumer.addRecord(new ConsumerRecord<>("in", 0, offset++, null, value.getBytes(StandardCharsets.UTF_8)));
        return consumer;
    }
    /**
     * {@code new MockProducer<>(true, serializer, serializer)}; that constructor is gone in 4.x, where the one with a partitioner
     * (none: the producer's own) takes its place.
     */
    @SuppressWarnings("unchecked")
    private static MockProducer<byte[], byte[]> producer() {
        var serializer = new ByteArraySerializer();
        try {
            return MockProducer.class.getConstructor(boolean.class, org.apache.kafka.common.serialization.Serializer.class,
                    org.apache.kafka.common.serialization.Serializer.class).newInstance(true, serializer, serializer);
        } catch (NoSuchMethodException fourX) {
            try {
                return MockProducer.class.getConstructor(boolean.class, org.apache.kafka.clients.producer.Partitioner.class,
                        org.apache.kafka.common.serialization.Serializer.class, org.apache.kafka.common.serialization.Serializer.class)
                        .newInstance(true, null, serializer, serializer);
            } catch (ReflectiveOperationException e) {
                throw new IllegalStateException(e);
            }
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(e);
        }
    }

    @Test void theConsumedPositionIsStagedAsTheNextOffsetOnce() throws Exception {
        try (var input = new GroupInput(consumer("a")); var producer = producer()) {
            producer.initTransactions();
            producer.beginTransaction();
            var record = input.consume(new KafkaActorSession.Deadline(5000));
            assertThat(record.offset()).isZero();
            assertThat(input.holdsRecord()).isTrue();
            input.stage(producer);
            input.stage(producer); // a retried commit stages again; nothing new is sent
            assertThat(producer.consumerGroupOffsetsHistory()).hasSize(0); // not visible until the transaction commits
            producer.commitTransaction();
            assertThat(producer.consumerGroupOffsetsHistory()).hasSize(1);
            assertThat(producer.consumerGroupOffsetsHistory().get(0).values().iterator().next().get(INPUT)).isEqualTo(new OffsetAndMetadata(1));
        }
    }

    /** What the record carries is reported for the request's input and the definition to judge; the consuming half never compares it, so no value ends the session (#525, S21). */
    @Test void aConsumerReturnsWhatItConsumedWhateverTheValueAndLeavesJudgingItToAdmissionAndTheDefinition() throws Exception {
        try (var input = new GroupInput(consumer("other")); var producer = producer()) {
            producer.initTransactions();
            producer.beginTransaction();
            var record = input.consume(new KafkaActorSession.Deadline(5000));
            assertThat(new String(record.value(), StandardCharsets.UTF_8)).isEqualTo("other");
            input.stage(producer);
            producer.commitTransaction();
            assertThat(producer.consumerGroupOffsetsHistory()).hasSize(1);
        }
    }

    @Test void twoRecordsDeliveredToASingleRecordTransactionFailExplicitly() {
        try (var input = new GroupInput(consumer("a", "b"))) {
            assertThatThrownBy(() -> input.consume(new KafkaActorSession.Deadline(5000)))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("more than one record");
        }
    }

    @Test void aSecondConsumeInTheSameTransactionIsRefused() throws Exception {
        try (var input = new GroupInput(consumer("a"))) {
            input.consume(new KafkaActorSession.Deadline(5000));
            assertThatThrownBy(() -> input.consume(new KafkaActorSession.Deadline(5000)))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("already staged");
        }
    }

    @Test void anAbortedTransactionRewindsItsPositionAndACommittedOneKeepsIt() throws Exception {
        var consumer = consumer("a");
        try (var input = new GroupInput(consumer)) {
            input.consume(new KafkaActorSession.Deadline(5000));
            assertThat(consumer.position(INPUT)).isEqualTo(1);
            input.ended(false);
            assertThat(input.holdsRecord()).isFalse();
            assertThat(consumer.position(INPUT)).as("the aborted record is read again").isZero();
            consumer.seek(INPUT, 1);
            consumer.addRecord(new ConsumerRecord<>("in", 0, 1L, null, "b".getBytes(StandardCharsets.UTF_8)));
            input.consume(new KafkaActorSession.Deadline(5000));
            input.ended(true);
            assertThat(consumer.position(INPUT)).as("a committed record is not rewound").isEqualTo(2);
        }
    }
}
