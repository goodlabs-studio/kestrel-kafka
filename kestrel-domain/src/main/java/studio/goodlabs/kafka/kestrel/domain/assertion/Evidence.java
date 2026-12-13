// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.state.StateSnapshot;

/**
 * The evidence of a run, as an {@link EvidenceAssertion} sees it once the trace is complete. The three
 * kinds stay separate and are never substituted for each other (ADR-0016 section 7, ADR-0006 section 1): the
 * backend's events ({@link #trace()}), the state witnesses the run took ({@link #witnesses()}) and what the
 * workload reported, which is client-reported application evidence ({@link #workload()}).
 */
public record Evidence(List<ScenarioEvent> trace, Map<String, StateSnapshot> witnesses, Optional<WorkloadObservations> workload) {

    public Evidence {
        trace = List.copyOf(trace);
        witnesses = Map.copyOf(witnesses);
        Objects.requireNonNull(workload, "workload");
    }

    /** The witness a step took under {@code name}; the runner guarantees every one an assertion declared is here. */
    public StateSnapshot witness(String name) {
        StateSnapshot snapshot = witnesses.get(name);
        if (snapshot == null) {
            throw new AssertionEvidenceException("no witness named " + name + " was taken");
        }
        return snapshot;
    }

    /** What the workload reported, as {@code type}, if it reported that kind of observation at all. */
    public <T extends WorkloadObservations> Optional<T> reported(Class<T> type) {
        return workload.flatMap(w->type.isInstance(w)?Optional.of(type.cast(w)):w instanceof WorkloadObservationBundle b?b.find(type):Optional.empty());
    }

    /** What the workload reported, as {@code type}; it is evidence the assertion needs, so its absence is not a pass. */
    public <T extends WorkloadObservations> T workload(Class<T> type) {
        return reported(type)
                .orElseThrow(() -> new AssertionEvidenceException(
                        "the workload did not report " + type.getSimpleName() + ", which the assertion reads"));
    }
}
