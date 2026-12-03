// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.capability.ObservationCapabilities;
import studio.goodlabs.kafka.kestrel.domain.event.RequestId;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;

/**
 * How many requests, or responses, of an API the complete trace holds (D7-10), compared exactly, at least or at most. "At
 * most" and "exactly" are claims about the whole run, which only a complete trace supports, and the runner evaluates only
 * on one. A response is counted for the API of the request it answers; one that answers a request the trace never observed
 * cannot be attributed to an API, so a response count cannot be decided and the oracle says so rather than guess.
 */
public final class CountOracle implements EvidenceAssertion {

    /** What is counted. */
    public enum Target {
        REQUESTS,
        RESPONSES
    }

    private final KafkaApiKey api;
    private final Target target;
    private final Comparison comparison;
    private final long expected;
    private final String afterWitness;
    private final String throughWitness;

    public CountOracle(KafkaApiKey api, Target target, Comparison comparison, long expected) {
        this(api,target,comparison,expected,"");
    }

    /** Count events strictly after the independently captured partition-offset frontier. */
    public CountOracle(KafkaApiKey api, Target target, Comparison comparison, long expected, String afterWitness) {
        this(api,target,comparison,expected,afterWitness,"");
    }
    /** Count in (after, through], using independently captured frontiers. */
    public CountOracle(KafkaApiKey api, Target target, Comparison comparison, long expected, String afterWitness,String throughWitness) {
        this.afterWitness = Objects.requireNonNull(afterWitness,"afterWitness");
        this.throughWitness=Objects.requireNonNull(throughWitness,"throughWitness");
        if(!throughWitness.isEmpty() && (afterWitness.isEmpty() || afterWitness.equals(throughWitness))) throw new IllegalArgumentException("closed count window requires distinct start and end witnesses");
        this.api = Objects.requireNonNull(api, "api");
        this.target = Objects.requireNonNull(target, "target");
        this.comparison = Objects.requireNonNull(comparison, "comparison");
        if (expected < 0) {
            throw new IllegalArgumentException("a count is not negative: " + expected);
        }
        this.expected = expected;
    }

    public KafkaApiKey api() { return api; }
    public Target target() { return target; }
    public Comparison comparison() { return comparison; }
    public long expected() { return expected; }
    public String afterWitness() { return afterWitness; }
    public String throughWitness() { return throughWitness; }

    @Override
    public String name() {
        return (target == Target.REQUESTS ? "request" : "response") + " count of API " + api.value() + " is " + comparison.words() + " " + expected + (afterWitness.isEmpty()?"":" after "+afterWitness)+(throughWitness.isEmpty()?"":" through "+throughWitness);
    }

    @Override
    public List<WitnessRequirement> witnesses() {
        if(afterWitness.isEmpty()) return List.of();
        var start=new WitnessRequirement(afterWitness,"partition-offsets",studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee.AT_LEAST_FRONTIER);
        return throughWitness.isEmpty()?List.of(start):List.of(start,new WitnessRequirement(throughWitness,"partition-offsets",studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee.AT_LEAST_FRONTIER));
    }

    @Override
    public Set<CapabilityRequirement> requires() {
        Set<CapabilityRequirement> required = new LinkedHashSet<>();
        required.add(new CapabilityRequirement(CoreCapabilities.OBSERVATION));
        required.add(new CapabilityRequirement(ObservationCapabilities.REQUEST_OBSERVED));
        if (target == Target.RESPONSES) {
            required.add(new CapabilityRequirement(ObservationCapabilities.RESPONSE_WRITTEN));
        }
        return Set.copyOf(required);
    }

    @Override
    public AssertionResult evaluate(Evidence evidence) {
        List<ScenarioEvent> trace = evidence.trace();
        Map<RequestId, KafkaApiKey> apis = ResponseReading.apis(trace);
        long frontier = afterWitness.isEmpty()?0:evidence.witness(afterWitness).frontier().orElseThrow(()->new AssertionEvidenceException("missing count frontier"));
        long end=throughWitness.isEmpty()?trace.size():evidence.witness(throughWitness).frontier().orElseThrow(()->new AssertionEvidenceException("missing closing count frontier"));
        if(frontier<0 || frontier>end || end>trace.size()) throw new AssertionEvidenceException("invalid count frontier");
        long count = 0;
        if (target == Target.REQUESTS) {
            count = trace.stream().filter(ScenarioEvent.RequestObserved.class::isInstance).map(ScenarioEvent.RequestObserved.class::cast).filter(r->r.sequence()>frontier && r.sequence()<=end && r.api().equals(api)).map(ScenarioEvent.RequestObserved::requestId).distinct().count();
        } else {
            Set<RequestId> unknown = new HashSet<>();
            for (ScenarioEvent event : trace) {
                if (event instanceof ScenarioEvent.ResponseWritten response && response.sequence()>frontier && response.sequence()<=end) {
                    KafkaApiKey of = apis.get(response.requestId());
                    if (of == null) {
                        unknown.add(response.requestId());
                    } else if (of.equals(api)) {
                        count++;
                    }
                }
            }
            if (!unknown.isEmpty()) {
                throw new AssertionEvidenceException("a response answers request " + unknown.iterator().next().value()
                        + ", which the trace never observed, so it cannot be attributed to an API and the count is not decided");
            }
        }
        return comparison.holds(count, expected)
                ? AssertionResult.pass(name())
                : AssertionResult.fail(name(), "the trace holds " + count + ", not " + comparison.words() + " " + expected);
    }
}
