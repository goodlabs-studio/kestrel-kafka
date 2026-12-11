// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.kafkaactors.internal;

import java.time.Duration;
import java.util.List;
import java.util.Set;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;

/**
 * The narrow part of a Kafka consumer a group member uses. It exists so that the member's lifecycle contract (stop signalling,
 * deadlines, interruption, ownership) can be verified against a controlled consumer, while real Kafka semantics are exercised by the
 * integration suites that use {@link #of(KafkaConsumer)}.
 */
interface MemberConsumer {
    void subscribe(List<String> topics, ConsumerRebalanceListener listener);
    ConsumerRecords<byte[], byte[]> poll(Duration timeout);
    Set<TopicPartition> assignment();
    void commitSync(Duration timeout);
    void wakeup();
    void close(Duration timeout);

    static MemberConsumer of(KafkaConsumer<byte[], byte[]> consumer) {
        return new MemberConsumer() {
            @Override public void subscribe(List<String> topics, ConsumerRebalanceListener listener) { consumer.subscribe(topics, listener); }
            @Override public ConsumerRecords<byte[], byte[]> poll(Duration timeout) { return consumer.poll(timeout); }
            @Override public Set<TopicPartition> assignment() { return consumer.assignment(); }
            @Override public void commitSync(Duration timeout) { consumer.commitSync(timeout); }
            @Override public void wakeup() { consumer.wakeup(); }
            @Override @SuppressWarnings("deprecation") // close(Duration) is deprecated in 4.x; close(CloseOptions) does not exist in 3.x
            public void close(Duration timeout) { consumer.close(timeout); }
        };
    }
}
