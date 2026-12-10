// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation;

/**
 * What a workload actually read back through the system under test, one observation per declared readback phase
 * (#455). It is client-reported application evidence: the client reports the records it observed, never a belief
 * that an expectation held, and never a copy of the expectation. {@link ReadbackOracle} judges it.
 */
public record ReadbackReport(List<Observation> observations) implements WorkloadObservations {

    /** One record as the client saw it. A null key is distinct from an empty key. */
    public record ObservedRecord(int partition, long offset, String key, String value) {
        public ObservedRecord {
            if (partition < 0 || offset < 0) {
                throw new IllegalArgumentException("negative partition or offset");
            }
        }
    }

    /** The records read back for the declared phase {@code phase} (its zero-based position), under {@code isolation}. */
    public record Observation(int phase, ReadIsolation isolation, List<ObservedRecord> records) {
        public Observation {
            if (phase < 0) {
                throw new IllegalArgumentException("negative phase");
            }
            Objects.requireNonNull(isolation, "isolation");
            records = List.copyOf(records);
        }
    }

    public ReadbackReport {
        observations = List.copyOf(observations);
        if (observations.isEmpty()) {
            throw new IllegalArgumentException("a readback report holds at least one observation");
        }
        Set<Integer> phases = new HashSet<>();
        for (Observation observation : observations) {
            if (!phases.add(observation.phase())) {
                throw new IllegalArgumentException("phase " + observation.phase() + " is reported twice");
            }
        }
    }

    Optional<Observation> find(int phase) {
        return observations.stream().filter(o -> o.phase() == phase).findFirst();
    }
}
