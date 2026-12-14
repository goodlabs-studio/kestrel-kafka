// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation;
import studio.goodlabs.kafka.kestrel.domain.state.StateAnswer;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateValue;

/**
 * The reads a typed actor plan declares, judged from what the client reports it read (#455). A prefix read
 * (Readback, ReadTopics) applies a positional-prefix rule to each declared topic. A
 * window read (ReadValuesWindow, NoCommittedRecords) is exact: the values read from the one declared partition are the
 * declared values in order and nothing else was read, so an empty window means nothing was visible. An action the
 * client did not report is never judged as read: the evidence is missing, not matching. Receipt shape, attribution and
 * window duration are checked at admission, not here.
 */
public record ActorReadOracle(List<Expected> reads) implements EvidenceAssertion, ActionReferences {
    @Override public List<ActionRef> references(){return reads.stream().map(Expected::action).toList();}

    /** One declared read, by the 1-based action of its action. */
    public sealed interface Expected permits Prefix, Window, Log {
        ActionRef action();
        ActorReadReport.Kind kind();
        ReadIsolation isolation();
    }

    /**
     * A window read beside an independent log witness (#525, S23): the values the client read from the one declared partition are exactly the values of the
     * complete log the witness {@code witness} took of the same partition at the same isolation. It is the definition's statement of the comparison that the
     * request which names the witness requires ({@code ReadValuesWindow.logWitness}), and the only statement such a window can have.
     */
    public record Log(ActionRef action, ReadIsolation isolation, String topic, int partition, String witness) implements Expected {
        public Log {
            Objects.requireNonNull(action, "action");
            Objects.requireNonNull(isolation, "isolation");
            Objects.requireNonNull(topic, "topic");
            Objects.requireNonNull(witness, "witness");
            if (topic.isEmpty() || witness.isBlank() || partition < 0) {
                throw new IllegalArgumentException("invalid window agreement");
            }
        }

        @Override public ActorReadReport.Kind kind() { return ActorReadReport.Kind.READ_WINDOW; }
    }

    /** One record that must be read at its actual offset, with exactly its key (null is not empty) and value. */
    public record ExpectedRecord(int partition, long offset, String key, String value) {
        public ExpectedRecord {
            if (partition < 0 || offset < 0) {
                throw new IllegalArgumentException("negative partition or offset");
            }
            Objects.requireNonNull(value, "value");
        }
    }

    /** The records one topic must begin with. */
    public record TopicPrefix(String topic, List<ExpectedRecord> records) {
        public TopicPrefix {
            Objects.requireNonNull(topic, "topic");
            records = List.copyOf(records);
            if (topic.isEmpty() || records.isEmpty()) {
                throw new IllegalArgumentException("a topic readback needs a topic and records");
            }
            // a prefix is positional per partition: its offsets strictly increase within each partition
            var last = new java.util.HashMap<Integer, Long>();
            for (ExpectedRecord record : records) {
                if (record.offset() <= last.getOrDefault(record.partition(), -1L)) throw new IllegalArgumentException("readback offsets must increase within a partition");
                last.put(record.partition(), record.offset());
            }
        }
    }

    public record Prefix(ActionRef action, ActorReadReport.Kind kind, ReadIsolation isolation, List<TopicPrefix> topics) implements Expected {
        public Prefix {
            Objects.requireNonNull(kind, "kind");
            Objects.requireNonNull(isolation, "isolation");
            topics = List.copyOf(topics);
            if (topics.isEmpty() || topics.stream().map(TopicPrefix::topic).distinct().count() != topics.size()
                    || kind != ActorReadReport.Kind.READBACK && kind != ActorReadReport.Kind.READ_TOPICS) {
                throw new IllegalArgumentException("invalid prefix read");
            }
        }
    }

    public record Window(ActionRef action, ActorReadReport.Kind kind, ReadIsolation isolation, String topic, int partition, List<String> values)
            implements Expected {
        public Window {
            Objects.requireNonNull(kind, "kind");
            Objects.requireNonNull(isolation, "isolation");
            Objects.requireNonNull(topic, "topic");
            values = List.copyOf(values);
            if (topic.isEmpty() || partition < 0
                    || kind != ActorReadReport.Kind.READ_WINDOW && kind != ActorReadReport.Kind.NO_COMMITTED_RECORDS
                    || kind == ActorReadReport.Kind.NO_COMMITTED_RECORDS && !values.isEmpty()) {
                throw new IllegalArgumentException("invalid window read");
            }
        }
    }

    public ActorReadOracle {
        reads = List.copyOf(reads);
        if (reads.isEmpty() || reads.stream().map(Expected::action).distinct().count() != reads.size()) {
            throw new IllegalArgumentException("invalid read obligations");
        }
    }

    @Override
    public String name() {
        return "required actor reads";
    }

    @Override
    public boolean requiresWorkload() {
        return true;
    }

    @Override
    public List<WitnessRequirement> witnesses() {
        return reads.stream().filter(Log.class::isInstance).map(r -> WitnessRequirement.unordered(((Log) r).witness(), "log")).toList();
    }

    /** The values of the complete, scoped log a witness took, or the evidence is unusable. */
    private static List<String> witnessed(Evidence evidence, Log read) {
        var snapshot = evidence.witness(read.witness());
        if (!(snapshot.query() instanceof StateQuery.LogRead query) || !query.partition().equals(new TopicPartition(read.topic(), read.partition())) || query.isolation() != read.isolation()
                || !(snapshot.answer() instanceof StateAnswer.Present p) || !(p.value() instanceof StateValue.LogValue log) || !log.complete() || log.records().size() > query.maxRecords()) {
            throw new AssertionEvidenceException("missing complete scoped log witness " + read.witness());
        }
        var values = new ArrayList<String>();
        long offset = log.logStart() - 1;
        for (var record : log.records()) {
            if (record.offset() <= offset || record.offset() >= log.end() || record.value() == null) {
                throw new AssertionEvidenceException("invalid record in witness " + read.witness());
            }
            offset = record.offset();
            var value = new String(record.value(), StandardCharsets.UTF_8);
            if (!Arrays.equals(record.value(), value.getBytes(StandardCharsets.UTF_8))) {
                throw new AssertionEvidenceException("invalid UTF-8 in witness " + read.witness());
            }
            values.add(value);
        }
        return values;
    }

    @Override
    public AssertionResult evaluate(Evidence evidence) {
        ActorReadReport report = evidence.workload(ActorReadReport.class);
        for (Expected expected : reads) {
            ActorReadReport.Read seen = report.find(expected.action()).filter(r -> r.kind() == expected.kind()).orElseThrow(() ->
                    new AssertionEvidenceException("the workload did not report the " + expected.kind() + " read of action " + expected.action()));
            String label = "action " + expected.action();
            if (seen.isolation() != expected.isolation()) {
                return AssertionResult.fail(name(), label + " was read as " + seen.isolation() + ", not as the declared " + expected.isolation());
            }
            if (expected instanceof Prefix prefix) {
                for (TopicPrefix topic : prefix.topics()) {
                    var observed = seen.records().stream().filter(r -> r.topic().equals(topic.topic())).toList();
                    var mismatch = ReadbackMatching.prefixMismatch(label + " topic " + topic.topic(), topic.records(), observed);
                    if (mismatch.isPresent()) {
                        return AssertionResult.fail(name(), mismatch.get());
                    }
                }
            } else if (expected instanceof Log agreement) {
                var values = new ArrayList<String>();
                for (var record : seen.records()) {
                    if (!record.topic().equals(agreement.topic()) || record.partition() != agreement.partition()) {
                        return AssertionResult.fail(name(), label + " read a record of " + record.topic() + "-" + record.partition()
                                + ", outside the window of " + agreement.topic() + "-" + agreement.partition() + " that witness " + agreement.witness() + " took");
                    }
                    if (record.value() == null) {
                        return AssertionResult.fail(name(), label + " read a record with no value, which the independent log never holds");
                    }
                    values.add(record.value());
                }
                if (!values.equals(witnessed(evidence, agreement))) {
                    return AssertionResult.fail(name(), label + " read values that differ from the independent complete log " + agreement.witness());
                }
            } else if (expected instanceof Window window) {
                var values = new ArrayList<String>();
                for (var record : seen.records()) {
                    if (!record.topic().equals(window.topic()) || record.partition() != window.partition()) {
                        return AssertionResult.fail(name(), label + " read a record of " + record.topic() + "-" + record.partition()
                                + ", outside the declared window of " + window.topic() + "-" + window.partition());
                    }
                    values.add(record.value());
                }
                if (!values.equals(window.values())) {
                    return AssertionResult.fail(name(), label + " read " + values.size() + " values that differ from the declared "
                            + window.values().size() + (window.kind() == ActorReadReport.Kind.NO_COMMITTED_RECORDS ? " (none must be visible)" : ""));
                }
            }
        }
        return AssertionResult.pass(name());
    }
}
