// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.outcome;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.TreeMap;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.state.StateAnswer;
import studio.goodlabs.kafka.kestrel.domain.state.StateSnapshot;

/**
 * What a run's evidence was, in summary (D7-18, D9-08): the trace it judged and every witness it took, each with its
 * provenance. A reference to evidence, not the evidence: it carries no event bodies and no witness values, so it is bounded and
 * cannot leak what a record held. It is present only for a run whose trace the backend completed; a run that could not
 * establish a complete trace has no evidence summary, and says nothing as though it had.
 */
public record EvidenceSummary(TraceSummary trace, List<WitnessSummary> witnesses) {

    public EvidenceSummary {
        Objects.requireNonNull(trace, "trace");
        witnesses = List.copyOf(witnesses);
    }

    /** The trace: whether the backend completed it, how many events it holds, their sequence span and a count per event type. */
    public record TraceSummary(boolean complete, int events, long firstSequence, long lastSequence, Map<String, Integer> byType) {
        public TraceSummary {
            byType = java.util.Collections.unmodifiableMap(new TreeMap<>(byType));
        }
    }

    /**
     * One witness: the name of the step that took it, its kind, what the backend answered ({@code present},
     * {@code unsupported} or {@code unavailable}, never converted into each other), the ordering it gives against the trace
     * (and the frontier, if it stated one) and where the state was read from.
     */
    public record WitnessSummary(String name, String kind, String answer, String guarantee, OptionalLong frontier, String provenance) {
        public WitnessSummary {
            Objects.requireNonNull(name, "name");
            Objects.requireNonNull(kind, "kind");
            Objects.requireNonNull(answer, "answer");
            Objects.requireNonNull(guarantee, "guarantee");
            Objects.requireNonNull(frontier, "frontier");
            Objects.requireNonNull(provenance, "provenance");
        }
    }

    /** Summarises a trace and the witnesses taken, in the order the map yields them. */
    public static EvidenceSummary of(boolean complete, List<ScenarioEvent> trace, Map<String, StateSnapshot> witnesses) {
        Map<String, Integer> byType = new TreeMap<>();
        for (ScenarioEvent event : trace) {
            byType.merge(event.getClass().getSimpleName(), 1, Integer::sum);
        }
        long first = trace.isEmpty() ? 0 : trace.get(0).sequence();
        long last = trace.isEmpty() ? 0 : trace.get(trace.size() - 1).sequence();
        List<WitnessSummary> taken = new ArrayList<>();
        witnesses.forEach((name, snapshot) -> taken.add(new WitnessSummary(
                name,
                snapshot.query().kind(),
                snapshot.answer() instanceof StateAnswer.Present ? "present"
                        : snapshot.answer() instanceof StateAnswer.Unsupported ? "unsupported" : "unavailable",
                snapshot.guarantee().name().toLowerCase(java.util.Locale.ROOT).replace('_', '-'),
                snapshot.frontier(),
                snapshot.provenance())));
        return new EvidenceSummary(new TraceSummary(complete, trace.size(), first, last, byType), taken);
    }
}
