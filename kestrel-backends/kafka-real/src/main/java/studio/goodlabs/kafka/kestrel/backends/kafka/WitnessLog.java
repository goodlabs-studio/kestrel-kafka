// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.backends.kafka;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.OptionalLong;
import java.util.Properties;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.InterruptException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee;
import studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation;
import studio.goodlabs.kafka.kestrel.domain.state.StateAnswer;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateSnapshot;
import studio.goodlabs.kafka.kestrel.domain.state.StateValue;

/** An unordered bounded log witness over the broker's separate witness listener. Never uses group membership or commits. */
final class WitnessLog {
    private static final Duration TIMEOUT = Duration.ofSeconds(30);
    private static final int MAX_RECORDS = 16384;
    private static final int MAX_BYTES = 1024 * 1024;
    private static final String PROVENANCE = "self-reported by the kafka backend through the witness listener (KafkaConsumer); not an independent conformance witness";
    private WitnessLog() {}

    static StateSnapshot read(String bootstrap, StateQuery.LogRead query) {
        var config = new Properties();
        config.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        config.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, query.isolation() == ReadIsolation.READ_COMMITTED ? "read_committed" : "read_uncommitted");
        config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "none");
        config.put(ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, false);
        config.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 256);
        config.put(ConsumerConfig.FETCH_MAX_BYTES_CONFIG, MAX_BYTES);
        config.put(ConsumerConfig.MAX_PARTITION_FETCH_BYTES_CONFIG, MAX_BYTES);
        config.put(ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, (int) TIMEOUT.toMillis());
        long deadline = System.nanoTime() + TIMEOUT.toNanos();
        var partition = new TopicPartition(query.partition().topic(), query.partition().partition());
        KafkaConsumer<byte[], byte[]> consumer = null;
        try {
            consumer = new KafkaConsumer<>(config);
            consumer.assign(List.of(partition));
            long start = consumer.beginningOffsets(List.of(partition), remaining(deadline)).get(partition);
            long end = consumer.endOffsets(List.of(partition), remaining(deadline)).get(partition);
            if (start < 0 || end < start) return unavailable(query, "invalid log boundaries");
            if (end - start > MAX_RECORDS) return unavailable(query, "log exceeds bounded offset range");
            consumer.seek(partition, start);
            List<StateValue.LogRecord> records = new ArrayList<>();
            long bytes = 0, previous = start - 1;
            boolean prefix = false;
            // position includes invisible transaction markers and aborted batches. An empty poll alone proves nothing.
            while (consumer.position(partition, remaining(deadline)) < end && !prefix) {
                var budget = remaining(deadline);
                var polled = consumer.poll(budget.compareTo(Duration.ofMillis(250)) < 0 ? budget : Duration.ofMillis(250));
                for (var record : polled.records(partition)) {
                    if (record.offset() <= previous || record.offset() >= end) return unavailable(query, "log changed or returned an invalid offset");
                    previous = record.offset();
                    if (records.size() == query.maxRecords()) { prefix = true; break; }
                    bytes += 32L + (record.key() == null ? 0 : record.key().length) + (record.value() == null ? 0 : record.value().length);
                    if (bytes > MAX_BYTES || records.size() == MAX_RECORDS) return unavailable(query, "log exceeds bounded witness size");
                    records.add(new StateValue.LogRecord(record.offset(), record.key(), record.value()));
                }
            }
            long position = consumer.position(partition, remaining(deadline));
            long observedStart = consumer.beginningOffsets(List.of(partition), remaining(deadline)).get(partition);
            long observedEnd = consumer.endOffsets(List.of(partition), remaining(deadline)).get(partition);
            if (observedStart != start || observedEnd != end || position > end || (!prefix && position != end))
                return unavailable(query, "log boundaries changed during read");
            return snapshot(query, new StateAnswer.Present(new StateValue.LogValue(start, end, records, !prefix)));
        } catch (InterruptException interrupted) {
            Thread.currentThread().interrupt();
            throw new BackendError.Cancelled("interrupted while reading log");
        } catch (org.apache.kafka.common.KafkaException failure) {
            return unavailable(query, "log could not be read completely: " + failure.getClass().getSimpleName());
        } finally {
            if (consumer != null) {
                // A cancellation must not be replaced by an interrupt from cleanup.
                try { closeImmediately(consumer); }
                catch (InterruptException interrupted) { Thread.currentThread().interrupt(); }
            }
        }
    }
    private static Duration remaining(long deadline) {
        long nanos = deadline - System.nanoTime();
        if (Thread.currentThread().isInterrupted()) throw new BackendError.Cancelled("interrupted while reading log");
        if (nanos <= 0) throw new org.apache.kafka.common.errors.TimeoutException("log witness deadline elapsed");
        return Duration.ofNanos(nanos);
    }
    private static StateSnapshot unavailable(StateQuery.LogRead query, String reason) {
        return snapshot(query, new StateAnswer.Unavailable(reason));
    }
    private static StateSnapshot snapshot(StateQuery.LogRead query, StateAnswer answer) {
        return new StateSnapshot(query, answer, OptionalLong.empty(), ConsistencyGuarantee.UNORDERED, PROVENANCE);
    }
    // close(Duration) is deprecated on the 4.x client line in favour of close(CloseOptions), which 3.x does not have; this backend
    // runs on both lines, so it keeps the call both share.
    @SuppressWarnings("deprecation")
    private static void closeImmediately(KafkaConsumer<byte[], byte[]> consumer) {
        consumer.close(Duration.ZERO);
    }
}
