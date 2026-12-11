// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.capability.ObservationCapabilities;
import studio.goodlabs.kafka.kestrel.domain.event.RequestId;
import studio.goodlabs.kafka.kestrel.domain.event.ResponseErrors;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;

/**
 * After a fault was applied, the API recovered within a declared bound (D7-11): some later request of {@code api}
 * got a clean response no more than {@code within} after the {@code FaultApplied} of {@code rule}. The bound is
 * measured on the backend's own timestamps, and the trace is complete when this runs (the runner guarantees it),
 * so "no clean response after the fault" is a conclusive {@code false}, not a missing observation.
 *
 * <ul>
 *   <li>the rule was never applied: the oracle cannot judge recovery from nothing, so it cannot decide (the run is
 *       {@code Invalid}), the same as {@link FaultEffectivenessOracle};
 *   <li>the response of the request the fault applied to is not a recovery;
 *   <li>a response whose errors were not reported (or were cut) that arrives within the bound, with no clean one
 *       before it, leaves the question open: it cannot decide;
 *   <li>a clean response only after the bound, or none, or only errors: the requirement is disproved.
 * </ul>
 */
public final class RecoveryOracle implements EvidenceAssertion {

    private final RuleId rule;
    private final KafkaApiKey api;
    private final Duration within;

    public RecoveryOracle(RuleId rule, KafkaApiKey api, Duration within) {
        this.rule = Objects.requireNonNull(rule, "rule");
        this.api = Objects.requireNonNull(api, "api");
        this.within = Objects.requireNonNull(within, "within");
        if (within.isNegative()) {
            throw new IllegalArgumentException("the recovery bound is not negative: " + within);
        }
    }

    @Override
    public String name() {
        return "after rule " + rule.value() + " was applied, API " + api.value() + " recovered within " + within;
    }

    @Override
    public List<WitnessRequirement> witnesses() {
        return List.of();
    }

    @Override
    public Set<CapabilityRequirement> requires() {
        return Set.of(
                new CapabilityRequirement(CoreCapabilities.OBSERVATION),
                new CapabilityRequirement(ObservationCapabilities.FAULT_APPLIED),
                new CapabilityRequirement(ObservationCapabilities.RESPONSE_WRITTEN),
                new CapabilityRequirement(ObservationCapabilities.RESPONSE_ERRORS));
    }

    @Override
    public AssertionResult evaluate(Evidence evidence) {
        List<ScenarioEvent> trace = evidence.trace();
        ScenarioEvent.FaultApplied applied = trace.stream()
                .filter(e -> e instanceof ScenarioEvent.FaultApplied f && f.ruleId().equals(rule))
                .map(e -> (ScenarioEvent.FaultApplied) e)
                .findFirst()
                .orElseThrow(() -> new AssertionEvidenceException("the backend recorded no FaultApplied for rule "
                        + rule.value() + ": there was no fault to recover from"));
        Map<RequestId, KafkaApiKey> apis = ResponseReading.apis(trace);
        boolean unknownWithin = false;
        Duration late = null;
        boolean anyResponse = false;
        for (ScenarioEvent event : trace) {
            if (!(event instanceof ScenarioEvent.ResponseWritten response) || response.sequence() <= applied.sequence()) {
                continue;
            }
            if (!api.equals(apis.get(response.requestId())) || response.requestId().equals(applied.requestId())) {
                continue;
            }
            anyResponse = true;
            Duration after = Duration.between(applied.timestamp(), response.timestamp());
            boolean inTime = after.compareTo(within) <= 0;
            switch (ResponseReading.reading(response)) {
                case CLEAN:
                    if (inTime) {
                        return AssertionResult.pass(name());
                    }
                    late = late == null ? after : late;
                    break;
                case UNKNOWN:
                    unknownWithin |= inTime;
                    break;
                default:
                    break;
            }
        }
        if (unknownWithin) {
            throw new AssertionEvidenceException("a response of API " + api.value() + " within " + within
                    + " of the fault did not report its errors completely, so whether it was clean is not known");
        }
        if (late != null) {
            return AssertionResult.fail(name(), "API " + api.value() + " recovered " + late + " after the fault, after the bound "
                    + within);
        }
        return AssertionResult.fail(name(), anyResponse
                ? "every later response of API " + api.value() + " reported an error"
                : "no later request of API " + api.value() + " was answered after the fault");
    }

    /** Value equality: two oracles with the same parameters make the same judgement. */
    @Override public boolean equals(Object other) {
        return other instanceof RecoveryOracle that && java.util.Objects.equals(rule, that.rule) && java.util.Objects.equals(api, that.api) && java.util.Objects.equals(within, that.within);
    }

    @Override public int hashCode() { return java.util.Objects.hash(rule, api, within); }
}
