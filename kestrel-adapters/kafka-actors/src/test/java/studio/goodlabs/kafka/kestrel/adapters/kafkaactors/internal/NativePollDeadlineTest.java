// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.kafkaactors.internal;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;

/**
 * A poll whose deadline arrives before its stop condition reports what it saw (consolidation design, S21): the statement of the poll judges that, and ending
 * the session instead leaves the run with no receipt for a poll that did run. The time is a clock the test advances, never a wait.
 */
class NativePollDeadlineTest {
    private static final TopicPartition P = new TopicPartition("orders", 0);

    private static MockConsumer<byte[], byte[]> consumer(String... values) {
        var consumer = new MockConsumer<byte[], byte[]>(OffsetResetStrategy.EARLIEST);
        consumer.assign(List.of(P));
        consumer.updateBeginningOffsets(Map.of(P, 0L));
        long offset = 0;
        for (var value : values) consumer.addRecord(new ConsumerRecord<>("orders", 0, offset++, null, value.getBytes(StandardCharsets.UTF_8)));
        return consumer;
    }

    @Test void aPollThatReachesItsDeadlineBeforeItsStopConditionReportsTheRecordsItReceived() throws Exception {
        var clock = new AtomicLong();
        var deadline = new KafkaActorSession.Deadline(1000, clock::get);
        var consumer = consumer("one");
        // the first poll delivers the record; the stop condition wants two, and the next poll finds the budget spent
        consumer.schedulePollTask(() -> clock.set(2_000_000_000L));
        var errors = new ArrayList<String>();
        var codes = new ArrayList<Integer>();

        var seen = KafkaActorSession.poll(consumer, "orders", "reader", deadline, got -> got.size() >= 2, false, errors, codes);

        assertThat(seen).extracting(r -> r.value()).containsExactly("one");
        assertThat(errors).isEmpty();
    }

    @Test void aPollThatReceivedNothingBeforeItsDeadlineReportsAnEmptyPoll() throws Exception {
        var clock = new AtomicLong();
        var deadline = new KafkaActorSession.Deadline(1000, clock::get);
        var consumer = consumer();
        consumer.schedulePollTask(() -> clock.set(2_000_000_000L));

        var seen = KafkaActorSession.poll(consumer, "orders", "reader", deadline, got -> !got.isEmpty(), false, new ArrayList<>(), new ArrayList<>());

        assertThat(seen).isEmpty();
    }

    @Test void aPollWhoseStopConditionIsMetStopsAtOnceAndNeedsNoDeadline() throws Exception {
        var deadline = new KafkaActorSession.Deadline(1000, () -> 0L);

        var seen = KafkaActorSession.poll(consumer("one", "two"), "orders", "reader", deadline, got -> got.size() >= 2, false, new ArrayList<>(), new ArrayList<>());

        assertThat(seen).extracting(r -> r.value()).containsExactly("one", "two");
    }
}
