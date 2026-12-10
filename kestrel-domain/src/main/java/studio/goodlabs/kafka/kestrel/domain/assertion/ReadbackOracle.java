// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation;

/**
 * The client's own readback of each declared phase must begin with the declared records (#455, #496). The
 * obligation is a positional prefix, evaluated independently per topic-partition: each declared record must be
 * seen at its actual offset, with exactly the key (null is not empty) and value, in the declared isolation. A
 * record beyond the prefix does not fail the obligation, and nothing here proves absence after it; that needs an
 * absence or exact-state assertion. A phase the workload did not report is never judged as read: the evidence is
 * missing, not matching.
 */
public record ReadbackOracle(List<Expected> phases) implements EvidenceAssertion {

    /** One record that must be read at its actual offset. */
    public record ExpectedRecord(int partition, long offset, String key, String value) {
        public ExpectedRecord {
            if (partition < 0 || offset < 0) {
                throw new IllegalArgumentException("negative partition or offset");
            }
            Objects.requireNonNull(value, "value");
        }
    }

    /** The prefix the workload must read back for the declared phase {@code phase} (its zero-based position). */
    public record Expected(int phase, ReadIsolation isolation, List<ExpectedRecord> records) {
        public Expected {
            if (phase < 0) {
                throw new IllegalArgumentException("negative phase");
            }
            Objects.requireNonNull(isolation, "isolation");
            records = List.copyOf(records);
            if (records.isEmpty()) {
                throw new IllegalArgumentException("a readback needs records");
            }
        }
    }

    public ReadbackOracle {
        phases = List.copyOf(phases);
        if (phases.isEmpty() || phases.stream().map(Expected::phase).distinct().count() != phases.size()) {
            throw new IllegalArgumentException("invalid readback obligations");
        }
    }

    @Override
    public String name() {
        return "required client readback";
    }

    @Override
    public boolean requiresWorkload() {
        return true;
    }

    @Override
    public List<WitnessRequirement> witnesses() {
        return List.of();
    }

    @Override
    public AssertionResult evaluate(Evidence evidence) {
        ReadbackReport report = evidence.workload(ReadbackReport.class);
        for (Expected expected : phases) {
            ReadbackReport.Observation seen = report.find(expected.phase()).orElseThrow(() ->
                    new AssertionEvidenceException("the workload did not report the readback of phase " + expected.phase()));
            if (seen.isolation() != expected.isolation()) {
                return AssertionResult.fail(name(), "phase " + expected.phase() + " was read as " + seen.isolation()
                        + ", not as the declared " + expected.isolation());
            }
            Map<Integer, List<ReadbackReport.ObservedRecord>> byPartition = new LinkedHashMap<>();
            for (ReadbackReport.ObservedRecord record : seen.records()) {
                byPartition.computeIfAbsent(record.partition(), p -> new ArrayList<>()).add(record);
            }
            Map<Integer, Integer> position = new LinkedHashMap<>();
            for (ExpectedRecord want : expected.records()) {
                int index = position.merge(want.partition(), 1, Integer::sum) - 1;
                List<ReadbackReport.ObservedRecord> got = byPartition.getOrDefault(want.partition(), List.of());
                if (index >= got.size()) {
                    return AssertionResult.fail(name(), "phase " + expected.phase() + " partition " + want.partition()
                            + " read back only " + got.size() + " of the declared records");
                }
                ReadbackReport.ObservedRecord record = got.get(index);
                if (record.offset() != want.offset() || !Objects.equals(record.key(), want.key())
                        || !want.value().equals(record.value())) {
                    return AssertionResult.fail(name(), "phase " + expected.phase() + " partition " + want.partition()
                            + " record " + index + " differs from the declared record at offset " + want.offset());
                }
            }
        }
        return AssertionResult.pass(name());
    }
}
