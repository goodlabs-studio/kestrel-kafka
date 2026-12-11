// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import java.util.HashSet;
import java.util.HashMap;
import studio.goodlabs.kafka.kestrel.domain.event.TopicReference;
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
    private final String namedTopic;

    public CountOracle(KafkaApiKey api, Target target, Comparison comparison, long expected) {
        this(api,target,comparison,expected,"");
    }

    /** Count events strictly after the independently captured partition-offset frontier. */
    public CountOracle(KafkaApiKey api, Target target, Comparison comparison, long expected, String afterWitness) {
        this(api,target,comparison,expected,afterWitness,"");
    }
    /** Count in (after, through], using independently captured frontiers. */
    public CountOracle(KafkaApiKey api, Target target, Comparison comparison, long expected, String afterWitness,String throughWitness) {
        this(api,target,comparison,expected,afterWitness,throughWitness,"");
    }

    /** Count only requests that explicitly name the topic (or their attributable responses).
     * All-topics discovery does not explicitly name a topic. Only APIs with typed topic observations are supported. */
    public CountOracle(KafkaApiKey api, Target target, Comparison comparison, long expected, String afterWitness, String throughWitness, String namedTopic) {
        this.namedTopic=Objects.requireNonNull(namedTopic,"namedTopic");
        if (!namedTopic.isEmpty() && (namedTopic.isBlank() || api.value()!=3 && api.value()!=2)) throw new IllegalArgumentException("named topic count requires Metadata or ListOffsets and a nonblank topic");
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
    public String namedTopic() { return namedTopic; }

    @Override
    public String name() {
        return (target == Target.REQUESTS ? "request" : "response") + " count of API " + api.value() + " is " + comparison.words() + " " + expected + (namedTopic.isEmpty()?"":" naming "+namedTopic) + (afterWitness.isEmpty()?"":" after "+afterWitness)+(throughWitness.isEmpty()?"":" through "+throughWitness);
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
        if(!namedTopic.isEmpty()) required.add(new CapabilityRequirement(ObservationCapabilities.TOPICS));
        if (target == Target.RESPONSES) {
            required.add(new CapabilityRequirement(ObservationCapabilities.RESPONSE_WRITTEN));
        }
        return Set.copyOf(required);
    }

    private boolean selects(ScenarioEvent.RequestObserved r) {
        if(namedTopic.isEmpty()) return true;
        var topics=r.details().topics().orElseThrow(()->new AssertionEvidenceException("missing named topic evidence"));
        var targets=topics.completeTargets().orElseThrow(()->new AssertionEvidenceException("truncated named topic evidence"));
        if(targets.stream().anyMatch(t->t.topic() instanceof TopicReference.Unresolved)) throw new AssertionEvidenceException("unresolved named topic evidence");
        return targets.stream().anyMatch(t->t.topic().equals(new TopicReference.Resolved(namedTopic)));
    }

    @Override
    public AssertionResult evaluate(Evidence evidence) {
        List<ScenarioEvent> trace = evidence.trace();
        Map<RequestId, KafkaApiKey> apis = ResponseReading.apis(trace);
        long frontier = afterWitness.isEmpty()?0:evidence.witness(afterWitness).frontier().orElseThrow(()->new AssertionEvidenceException("missing count frontier"));
        long end=throughWitness.isEmpty()?trace.size():evidence.witness(throughWitness).frontier().orElseThrow(()->new AssertionEvidenceException("missing closing count frontier"));
        if(frontier<0 || frontier>end || end>trace.size()) throw new AssertionEvidenceException("invalid count frontier");
        long count = 0;
        if (!namedTopic.isEmpty()) {
            Set<RequestId> seen = new HashSet<>();
            for (var event : trace) {
                if (event instanceof ScenarioEvent.RequestObserved r && !seen.add(r.requestId())) {
                    throw new AssertionEvidenceException("duplicate request identity");
                }
            }
        }
        if (target == Target.REQUESTS) {
            count = trace.stream().filter(ScenarioEvent.RequestObserved.class::isInstance).map(ScenarioEvent.RequestObserved.class::cast).filter(r->r.sequence()>frontier && r.sequence()<=end && r.api().equals(api)).filter(this::selects).map(ScenarioEvent.RequestObserved::requestId).distinct().count();
        } else {
            Set<RequestId> unknown = new HashSet<>();
            Map<RequestId,ScenarioEvent.RequestObserved> requests=new HashMap<>();
            Set<RequestId> answered = new HashSet<>();
            if(!namedTopic.isEmpty()) for(var event:trace) if(event instanceof ScenarioEvent.RequestObserved r) requests.put(r.requestId(),r);
            for (ScenarioEvent event : trace) {
                if (event instanceof ScenarioEvent.ResponseWritten response && response.sequence()>frontier && response.sequence()<=end) {
                    KafkaApiKey of = apis.get(response.requestId());
                    if (of == null) {
                        unknown.add(response.requestId());
                    } else if (of.equals(api)) {
                        if(!namedTopic.isEmpty()) {
                            var request=requests.get(response.requestId());
                            if(request==null || request.responseAttributionUnknown() || request.sequence()>=response.sequence()) throw new AssertionEvidenceException("ambiguous named topic response attribution");
                            if(!selects(request)) continue;
                            if(!answered.add(response.requestId())) throw new AssertionEvidenceException("duplicate named topic response");
                        }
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

    /** Value equality: two oracles with the same parameters make the same judgement. */
    @Override public boolean equals(Object other) {
        return other instanceof CountOracle that && java.util.Objects.equals(api, that.api) && java.util.Objects.equals(target, that.target) && java.util.Objects.equals(comparison, that.comparison) && java.util.Objects.equals(expected, that.expected) && java.util.Objects.equals(afterWitness, that.afterWitness) && java.util.Objects.equals(throughWitness, that.throughWitness) && java.util.Objects.equals(namedTopic, that.namedTopic);
    }

    @Override public int hashCode() { return java.util.Objects.hash(api, target, comparison, expected, afterWitness, throughWitness, namedTopic); }
}
