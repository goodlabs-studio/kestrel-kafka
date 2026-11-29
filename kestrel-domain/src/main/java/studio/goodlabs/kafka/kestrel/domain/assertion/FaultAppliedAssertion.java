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
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;

/**
 * The fault of {@code rule} was recorded as executed exactly {@code exactly} times. A portable, declarative protocol
 * assertion (the remote scenario definition of D9 carries it as data). It reads {@code FaultApplied} events, so it speaks
 * only about a <em>complete</em> trace, which the runner guarantees before it evaluates: on a trace the backend did not
 * complete a count says nothing about absence, and this class cannot tell, so it must never be given one.
 */
public record FaultAppliedAssertion(RuleId rule, int exactly) implements ProtocolAssertion {

    public FaultAppliedAssertion {
        Objects.requireNonNull(rule, "rule");
        if (exactly < 0) {
            throw new IllegalArgumentException("a count cannot be negative: " + exactly);
        }
    }

    @Override
    public String name() {
        return "fault-applied:" + rule.value() + "=" + exactly;
    }

    @Override
    public Set<CapabilityRequirement> requires() {
        return Set.of(
                new CapabilityRequirement(CoreCapabilities.OBSERVATION),
                new CapabilityRequirement(ObservationCapabilities.FAULT_APPLIED));
    }

    @Override
    public AssertionResult evaluate(List<ScenarioEvent> trace) {
        long applied = trace.stream()
                .filter(event -> event instanceof ScenarioEvent.FaultApplied fault && fault.ruleId().equals(rule))
                .count();
        if (applied == exactly) {
            return AssertionResult.pass(name());
        }
        return AssertionResult.fail(name(), "rule " + rule.value() + " was applied " + applied + " time(s), not " + exactly);
    }
}
