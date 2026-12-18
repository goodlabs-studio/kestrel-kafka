// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import java.util.List;
import java.util.Objects;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.identity.WitnessRef;
import studio.goodlabs.kafka.kestrel.domain.state.StateAnswer;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateValue;

/** Exact ordered record contents, including null versus empty bytes, within a complete log witness. */
public record ExactLogOracle(WitnessRef<StateQuery.LogRead> witness, TopicPartition partition, long expectedStart,
                             long expectedEnd, List<StateValue.LogRecord> records) implements EvidenceAssertion {
    public ExactLogOracle {
        Objects.requireNonNull(witness, "witness");
        Objects.requireNonNull(partition, "partition");
        records = List.copyOf(records);
        if (expectedStart < 0 || expectedEnd < expectedStart) {
            throw new IllegalArgumentException("invalid expected log range or witness name");
        }
        long previous = expectedStart - 1;
        for (var record : records) {
            if (record.offset() <= previous || record.offset() >= expectedEnd) {
                throw new IllegalArgumentException("expected offsets must increase within the log range");
            }
            previous = record.offset();
        }
    }

    @Override public String name() { return "exact-log:" + witness.name(); }

    @Override public List<WitnessRequirement> witnesses() {
        return List.of(WitnessRequirement.unordered(witness.name(), "log"));
    }

    @Override public AssertionResult evaluate(Evidence evidence) {
        var snapshot = evidence.witness(witness.name());
        if (!(snapshot.query() instanceof StateQuery.LogRead read) || !partition.equals(read.partition())
                || !(snapshot.answer() instanceof StateAnswer.Present present)
                || !(present.value() instanceof StateValue.LogValue log) || !log.complete()) {
            throw new AssertionEvidenceException("no complete log witness for " + partition);
        }
        long previous = log.logStart() - 1;
        for (var record : log.records()) {
            if (record.offset() <= previous || record.offset() >= log.end()) {
                throw new AssertionEvidenceException("log witness contains invalid offsets");
            }
            previous = record.offset();
        }
        if (log.records().size() > read.maxRecords()) {
            throw new AssertionEvidenceException("log witness exceeded requested record limit");
        }
        if (log.logStart() != expectedStart || log.end() != expectedEnd || !records.equals(log.records())) {
            return AssertionResult.fail(name(), "ordered record contents or log boundaries differ from expectation");
        }
        return AssertionResult.pass(name());
    }
}
