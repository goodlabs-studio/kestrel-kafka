// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.conformance;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Function;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;

/**
 * Independent evidence from the log itself: what a consumer that was not part of the workload reads from stated offset
 * ranges. A scan is authoritative only for the ranges it covered completely, so a partial scan establishes neither
 * uniqueness nor the absence of loss; it says "undecided", never "fine".
 *
 * <p>Identities stay structured: a record is a topic, a partition, an offset and a separate logical identity, never a
 * concatenated string to be split again. Coverage is decided by how far the consumer's position reached, not by counting
 * records, because offsets are not contiguous where Kafka does not make them so (transaction markers occupy offsets
 * that no consumer is shown).
 *
 * <p>The isolation level is part of the evidence: a {@code read_uncommitted} scan shows what was physically appended,
 * a {@code read_committed} scan shows what a consumer is allowed to see, and neither is the other.
 */
public final class PhysicalLogScan {

    private PhysicalLogScan() {}

    public enum Isolation {
        /** What was physically appended, aborted transactional records included. */
        PHYSICAL_APPEND,
        /** What a read_committed consumer is shown. */
        COMMITTED_VISIBILITY
    }

    /** A required offset range of one partition: {@code low} inclusive, {@code high} exclusive. */
    public record Range(String topic, int partition, long low, long high) {
        public Range {
            if (low < 0 || high < low) {
                throw new IllegalArgumentException("not an offset range: [" + low + ", " + high + ")");
            }
        }

        TopicPartition partitionKey() {
            return new TopicPartition(topic, partition);
        }
    }

    /** One record as the scan read it: where it is, and which logical record it carries. */
    public record Entry(String topic, int partition, long offset, String logicalId) {}

    public enum Verdict {
        /** The scan covered every required range and the property holds. */
        ESTABLISHED,
        /** The scan covered every required range and the property does not hold. */
        VIOLATED,
        /** The scan did not cover every required range: nothing is established or refuted. */
        UNDECIDED
    }

    /**
     * @param covered how far each required partition was read: offsets below this were seen, in order
     */
    public record Result(Isolation isolation, List<Range> required, Map<TopicPartition, Long> covered, List<Entry> entries) {

        public Result {
            required = List.copyOf(required);
            covered = Map.copyOf(covered);
            entries = List.copyOf(entries);
        }

        /** The ranges, or the parts of them, that the scan did not reach. */
        public List<Range> missing() {
            List<Range> missing = new ArrayList<>();
            for (Range range : required) {
                long reached = covered.getOrDefault(range.partitionKey(), 0L);
                long from = Math.max(range.low(), Math.min(reached, range.high()));
                if (reached < range.high() && from < range.high()) {
                    missing.add(new Range(range.topic(), range.partition(), Math.max(from, range.low()), range.high()));
                }
            }
            return missing;
        }

        /** Every required range was read to its high bound. */
        public boolean complete() {
            return missing().isEmpty();
        }

        /** Diagnostics for a partial scan, in words. */
        public List<String> diagnostics() {
            List<String> out = new ArrayList<>();
            for (Range m : missing()) {
                out.add("not read: " + m.topic() + "-" + m.partition() + " offsets [" + m.low() + ", " + m.high() + ")");
            }
            return out;
        }

        /** Entries inside a required range only: a record read beyond it is not evidence about the range. */
        private List<Entry> inRange() {
            List<Entry> in = new ArrayList<>();
            for (Entry entry : entries) {
                for (Range range : required) {
                    if (range.topic().equals(entry.topic()) && range.partition() == entry.partition()
                            && entry.offset() >= range.low() && entry.offset() < range.high()) {
                        in.add(entry);
                        break;
                    }
                }
            }
            return in;
        }

        /** No logical record occurs at two offsets of the scanned ranges. */
        public Verdict uniqueness() {
            if (!complete()) {
                return Verdict.UNDECIDED;
            }
            return duplicates().isEmpty() ? Verdict.ESTABLISHED : Verdict.VIOLATED;
        }

        /** Logical ids that occur more than once, with every place they occur. */
        public Map<String, List<Entry>> duplicates() {
            Map<String, List<Entry>> byId = new LinkedHashMap<>();
            for (Entry entry : inRange()) {
                byId.computeIfAbsent(entry.logicalId(), k -> new ArrayList<>()).add(entry);
            }
            byId.values().removeIf(list -> list.size() < 2);
            return byId;
        }

        /** Every expected logical id is present. Absence is evidence only of a complete scan. */
        public Verdict noLoss(Collection<String> expected) {
            if (!complete()) {
                return Verdict.UNDECIDED;
            }
            Set<String> present = new java.util.HashSet<>();
            inRange().forEach(e -> present.add(e.logicalId()));
            return present.containsAll(expected) ? Verdict.ESTABLISHED : Verdict.VIOLATED;
        }

        /** The expected ids that are not in the scanned ranges. Meaningful only when the scan is complete. */
        public List<String> lost(Collection<String> expected) {
            Set<String> present = new java.util.HashSet<>();
            inRange().forEach(e -> present.add(e.logicalId()));
            List<String> lost = new ArrayList<>();
            expected.forEach(id -> {
                if (!present.contains(id)) {
                    lost.add(id);
                }
            });
            return lost;
        }

        /**
         * The offsets the scan returned for each partition are strictly increasing. This is a property of the scan, not
         * of the records: it says nothing about whether logical records were appended in the order they should have
         * been. For that, see {@link #logicalOrder}.
         */
        public Verdict offsetsStrictlyIncreasing() {
            if (!complete()) {
                return Verdict.UNDECIDED;
            }
            Map<TopicPartition, Long> last = new HashMap<>();
            for (Entry entry : inRange()) {
                TopicPartition key = new TopicPartition(entry.topic(), entry.partition());
                Long before = last.put(key, entry.offset());
                if (before != null && before >= entry.offset()) {
                    return Verdict.VIOLATED;
                }
            }
            return Verdict.ESTABLISHED;
        }

        /**
         * The logical records of one partition were appended in the order given: read in offset order, the expected ids
         * that are present occur in the order of {@code expectedSequence}, each as its first occurrence (a repeat is
         * {@link #uniqueness}'s business). A record that is missing is {@link #noLoss}'s business, not an ordering fault.
         */
        public Verdict logicalOrder(String topic, int partition, List<String> expectedSequence) {
            if (!complete()) {
                return Verdict.UNDECIDED;
            }
            Map<String, Integer> rank = new HashMap<>();
            for (int i = 0; i < expectedSequence.size(); i++) {
                rank.putIfAbsent(expectedSequence.get(i), i);
            }
            List<Entry> ofPartition = new ArrayList<>();
            for (Entry entry : inRange()) {
                if (entry.topic().equals(topic) && entry.partition() == partition && rank.containsKey(entry.logicalId())) {
                    ofPartition.add(entry);
                }
            }
            ofPartition.sort(java.util.Comparator.comparingLong(Entry::offset));
            Set<String> seen = new java.util.HashSet<>();
            int highest = -1;
            for (Entry entry : ofPartition) {
                if (!seen.add(entry.logicalId())) {
                    continue;
                }
                int r = rank.get(entry.logicalId());
                if (r < highest) {
                    return Verdict.VIOLATED;
                }
                highest = r;
            }
            return Verdict.ESTABLISHED;
        }
    }

    /** Builds a result from what a reader saw. Pure; {@link #scan} feeds it from a real consumer. */
    public static Result of(
            Isolation isolation, List<Range> required, Map<TopicPartition, Long> covered, List<Entry> entries) {
        return new Result(isolation, required, covered, entries);
    }

    /**
     * Reads the required ranges with an independent consumer. Each range is read from its low bound until the
     * consumer's position reaches the high bound or the deadline passes; a range that was not reached stays missing.
     *
     * @param logicalId derives the logical identity of a record, kept apart from its position
     */
    public static Result scan(
            String bootstrap,
            Isolation isolation,
            List<Range> required,
            Function<ConsumerRecord<byte[], byte[]>, String> logicalId,
            Duration deadline) {
        Map<String, Object> config = new TreeMap<>();
        config.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        config.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, isolation == Isolation.PHYSICAL_APPEND ? "read_uncommitted" : "read_committed");
        config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "none");
        config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        Map<TopicPartition, Long> covered = new HashMap<>();
        List<Entry> entries = new ArrayList<>();
        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(config)) {
            for (Range range : required) {
                TopicPartition tp = range.partitionKey();
                consumer.assign(List.of(tp));
                consumer.seek(tp, range.low());
                long stop = System.nanoTime() + deadline.toNanos();
                while (consumer.position(tp) < range.high() && System.nanoTime() < stop) {
                    for (ConsumerRecord<byte[], byte[]> record : consumer.poll(Duration.ofMillis(300))) {
                        entries.add(new Entry(record.topic(), record.partition(), record.offset(), logicalId.apply(record)));
                    }
                }
                // The position is the evidence of coverage: offsets below it were seen or are not shown to a consumer.
                // It can only be trusted to the end of the log: a position past the log end is not reachable.
                long end = consumer.endOffsets(List.of(tp)).get(tp);
                long reached = Math.min(consumer.position(tp), Math.min(range.high(), end));
                covered.merge(tp, reached, Math::max);
            }
        }
        return new Result(isolation, required, covered, entries);
    }
}
