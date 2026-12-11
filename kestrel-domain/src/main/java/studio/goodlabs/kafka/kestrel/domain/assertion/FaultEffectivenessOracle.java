// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import java.util.List;
import java.util.Objects;
import java.util.Set;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.capability.ObservationCapabilities;
import studio.goodlabs.kafka.kestrel.domain.assertion.KafkaWorkloadReport.InputRecord;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;

/**
 * The fault the scenario depends on really happened and the application noticed (#69, R01): every named rule
 * has a {@code FaultApplied} in the complete trace, and the workload shows an effect the client could see (a
 * record it had to send again, or never saw acknowledged). A fault that did not take effect, or took effect
 * with no mark on the client, means the run did not test recovery, which is an ineffective test and not a
 * failure of the system under test: the run ends {@code Invalid}, never {@code Failed} and never a pass.
 *
 * <p>This is evidence about the test, not a verdict on the product: it passes when the test was meaningful.
 * The backend's {@code FaultApplied} alone is never taken as proof of the effect.
 */
public final class FaultEffectivenessOracle implements EvidenceAssertion {

    private final List<String> rules;

    public FaultEffectivenessOracle(List<String> rules) {
        this.rules = List.copyOf(Objects.requireNonNull(rules, "rules"));
        if (this.rules.isEmpty()) {
            throw new IllegalArgumentException("fault effectiveness names at least one rule");
        }
    }

    @Override
    public String name() {
        return "the fault took effect and the client noticed";
    }

    @Override
    public List<WitnessRequirement> witnesses() {
        return List.of();
    }

    @Override
    public boolean requiresWorkload() {
        return true;
    }

    @Override
    public Set<CapabilityRequirement> requires() {
        return Set.of(
                new CapabilityRequirement(CoreCapabilities.OBSERVATION),
                new CapabilityRequirement(ObservationCapabilities.FAULT_APPLIED));
    }

    @Override
    public AssertionResult evaluate(Evidence evidence) {
        for (String rule : rules) {
            boolean applied = evidence.trace().stream()
                    .anyMatch(e -> e instanceof ScenarioEvent.FaultApplied f && f.ruleId().value().equals(rule));
            if (!applied) {
                throw new AssertionEvidenceException("the backend recorded no FaultApplied for rule " + rule
                        + ": the fault did not take effect, so the run did not test recovery from it");
            }
        }
        KafkaWorkloadReport report = evidence.workload(KafkaWorkloadReport.class);
        boolean seen = report.inputs().stream().anyMatch(this::visible);
        if (!seen) {
            throw new AssertionEvidenceException("rules " + rules + " were applied and had no effect the client could "
                    + "see (every input was sent once and acknowledged): the fault did not disturb the workload, so "
                    + "the run says nothing about recovery");
        }
        return AssertionResult.pass(name());
    }

    private boolean visible(InputRecord input) {
        return input.sends() > 1 || !input.acknowledged();
    }

    /** Value equality: two oracles with the same parameters make the same judgement. */
    @Override public boolean equals(Object other) {
        return other instanceof FaultEffectivenessOracle that && java.util.Objects.equals(rules, that.rules);
    }

    @Override public int hashCode() { return java.util.Objects.hash(rules); }
}
