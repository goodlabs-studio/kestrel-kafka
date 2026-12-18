// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.capability.ObservationCapabilities;
import studio.goodlabs.kafka.kestrel.domain.event.PartitionReference;
import studio.goodlabs.kafka.kestrel.domain.event.RequestId;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.event.TopicReference;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateSnapshot;

/**
 * How many requests, or responses, of an API the complete trace holds (D7-10), compared exactly, at least, at most or between two bounds. "At
 * most" and "exactly" are claims about the whole run, which only a complete trace supports, and the runner evaluates only
 * on one. A response is counted for the API of the request it answers; one that answers a request the trace never observed
 * cannot be attributed to an API, so a response count cannot be decided and the oracle says so rather than guess.
 *
 * <p>What is counted can be narrowed by independent dimensions, each a claim of its own: a window (strictly after one independently captured
 * partition-offset frontier, through another), a topic the request explicitly names, a partition the request names, and, for responses, an error
 * code they report. Absence is the count {@code exactly 0}: {@link #never(KafkaApiKey)} states that no request of the API was observed and
 * {@link #neverReporting(KafkaApiKey, KafkaErrorCode)} that no response to a request of the API reported the error, which is the one claim that needs a
 * complete trace to be a proof.
 *
 * <p>The error filter reads what a response reported and no more. A response whose errors were not reported, or were cut before the code could be
 * seen, may or may not carry the code, so the count is an interval and not a number: when every value the interval allows satisfies the claim it
 * holds, when none does it fails (an error that <em>is</em> shown fails "never" even in a cut list), and when some do and some do not the oracle
 * cannot decide and says so ({@link AssertionEvidenceException}, which is {@code Invalid}), never a pass and never a failure it cannot prove.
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
    private final OptionalLong atMost;
    private final String afterWitness;
    private final String throughWitness;
    private final String namedTopic;
    private final Optional<TopicPartition> partition;
    private final Optional<KafkaErrorCode> error;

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
        this(api, target, comparison, expected, OptionalLong.empty(), afterWitness, throughWitness, namedTopic, Optional.empty(), Optional.empty());
    }

    private CountOracle(KafkaApiKey api, Target target, Comparison comparison, long expected, OptionalLong atMost, String afterWitness, String throughWitness,
            String namedTopic, Optional<TopicPartition> partition, Optional<KafkaErrorCode> error) {
        this.namedTopic=Objects.requireNonNull(namedTopic,"namedTopic");
        if (!namedTopic.isEmpty() && (namedTopic.isBlank() || api.value()!=3 && api.value()!=2)) throw new IllegalArgumentException("named topic count requires Metadata or ListOffsets and a nonblank topic");
        this.afterWitness = Objects.requireNonNull(afterWitness,"afterWitness");
        this.throughWitness=Objects.requireNonNull(throughWitness,"throughWitness");
        if(!throughWitness.isEmpty() && (afterWitness.isEmpty() || afterWitness.equals(throughWitness))) throw new IllegalArgumentException("closed count window requires distinct start and end witnesses");
        this.api = Objects.requireNonNull(api, "api");
        this.target = Objects.requireNonNull(target, "target");
        this.comparison = Objects.requireNonNull(comparison, "comparison");
        this.atMost = Objects.requireNonNull(atMost, "atMost");
        this.partition = Objects.requireNonNull(partition, "partition");
        this.error = Objects.requireNonNull(error, "error");
        if (expected < 0) {
            throw new IllegalArgumentException("a count is not negative: " + expected);
        }
        this.expected = expected;
        if (atMost.isPresent() && (comparison != Comparison.AT_LEAST || expected < 1 || atMost.getAsLong() <= expected)) {
            throw new IllegalArgumentException("a count between two bounds is at least a positive minimum and at most a greater maximum (use exactly, at least or at most for the rest)");
        }
        if (error.isPresent() && target != Target.RESPONSES) throw new IllegalArgumentException("only responses report an error, so an error filter counts responses");
        if (partition.isPresent() && (target != Target.REQUESTS || !namedTopic.isEmpty())) throw new IllegalArgumentException("a partition scope counts the requests that name the partition, and does not combine with a named topic");
    }

    /** No request of the API was observed in the whole run: the count {@code exactly 0}. */
    public static CountOracle never(KafkaApiKey api) {
        return new CountOracle(api, Target.REQUESTS, Comparison.EXACTLY, 0);
    }

    /** No response to a request of the API reported the error in the whole run: the count of responses reporting it is {@code exactly 0}. */
    public static CountOracle neverReporting(KafkaApiKey api, KafkaErrorCode error) {
        return new CountOracle(api, Target.RESPONSES, Comparison.EXACTLY, 0).reportingError(error);
    }

    /** The count is at least {@code minimum} and at most {@code maximum} (both positive and distinct: exactly, at least and at most state the rest), over (after, through]. */
    public static CountOracle between(KafkaApiKey api, Target target, long minimum, long maximum, String afterWitness, String throughWitness) {
        return new CountOracle(api, target, Comparison.AT_LEAST, minimum, OptionalLong.of(maximum), afterWitness, throughWitness, "", Optional.empty(), Optional.empty());
    }

    /** With {@link Comparison#AT_LEAST}: the count may also not exceed {@code maximum}, so the claim is a range. */
    public CountOracle andAtMost(long maximum) {
        return new CountOracle(api, target, comparison, expected, OptionalLong.of(maximum), afterWitness, throughWitness, namedTopic, partition, error);
    }

    /** Counts only the requests that name the partition. Their attribution must be complete in the window, and the window's witnesses must be offsets witnesses of the partition. */
    public CountOracle onPartition(TopicPartition selected) {
        return new CountOracle(api, target, comparison, expected, atMost, afterWitness, throughWitness, namedTopic, Optional.of(Objects.requireNonNull(selected, "partition")), error);
    }

    /** Counts only the responses that report the error (at the top level or for any entity); the claim is about responses, so the target must be {@link Target#RESPONSES}. */
    public CountOracle reportingError(KafkaErrorCode code) {
        return new CountOracle(api, target, comparison, expected, atMost, afterWitness, throughWitness, namedTopic, partition, Optional.of(Objects.requireNonNull(code, "error")));
    }

    public KafkaApiKey api() { return api; }
    public Target target() { return target; }
    public Comparison comparison() { return comparison; }
    public long expected() { return expected; }
    /** With {@link Comparison#AT_LEAST}: the count may not exceed this, so the claim is a range. */
    public OptionalLong atMost() { return atMost; }
    public String afterWitness() { return afterWitness; }
    public String throughWitness() { return throughWitness; }
    public String namedTopic() { return namedTopic; }
    public Optional<TopicPartition> partition() { return partition; }
    public Optional<KafkaErrorCode> error() { return error; }

    private long lowest() { return comparison == Comparison.AT_MOST ? 0 : expected; }

    private long highest() { return comparison == Comparison.AT_LEAST ? atMost.orElse(Long.MAX_VALUE) : expected; }

    @Override
    public String name() {
        return (target == Target.REQUESTS ? "request" : "response") + " count of API " + api.value()
                + error.map(code -> " reporting error " + code.value()).orElse("") + partition.map(p -> " on " + p).orElse("")
                + " is " + words() + (namedTopic.isEmpty()?"":" naming "+namedTopic) + (afterWitness.isEmpty()?"":" after "+afterWitness)+(throughWitness.isEmpty()?"":" through "+throughWitness);
    }

    @Override
    public List<WitnessRequirement> witnesses() {
        if(afterWitness.isEmpty()) return List.of();
        var start=new WitnessRequirement(afterWitness,"partition-offsets",ConsistencyGuarantee.AT_LEAST_FRONTIER);
        return throughWitness.isEmpty()?List.of(start):List.of(start,new WitnessRequirement(throughWitness,"partition-offsets",ConsistencyGuarantee.AT_LEAST_FRONTIER));
    }

    @Override
    public Set<CapabilityRequirement> requires() {
        Set<CapabilityRequirement> required = new LinkedHashSet<>(EvidenceAssertion.super.requires());
        required.add(new CapabilityRequirement(CoreCapabilities.OBSERVATION));
        required.add(new CapabilityRequirement(ObservationCapabilities.REQUEST_OBSERVED));
        if(!namedTopic.isEmpty()) required.add(new CapabilityRequirement(ObservationCapabilities.TOPICS));
        if (target == Target.RESPONSES) {
            required.add(new CapabilityRequirement(ObservationCapabilities.RESPONSE_WRITTEN));
        }
        if (error.isPresent()) required.add(new CapabilityRequirement(ObservationCapabilities.RESPONSE_ERRORS));
        return Set.copyOf(required);
    }

    private boolean selects(ScenarioEvent.RequestObserved r) {
        if(!namedTopic.isEmpty()) {
            var topics=r.details().topics().orElseThrow(()->new AssertionEvidenceException("missing named topic evidence"));
            var targets=topics.completeTargets().orElseThrow(()->new AssertionEvidenceException("truncated named topic evidence"));
            if(targets.stream().anyMatch(t->t.topic() instanceof TopicReference.Unresolved)) throw new AssertionEvidenceException("unresolved named topic evidence");
            return targets.stream().anyMatch(t->t.topic().equals(new TopicReference.Resolved(namedTopic)));
        }
        if(partition.isPresent()) {
            if(r.partitionsTruncated() || r.partitions().stream().anyMatch(p->p.topic() instanceof TopicReference.Unresolved)) throw new AssertionEvidenceException("partition attribution incomplete");
            return r.partitions().contains(new PartitionReference(new TopicReference.Resolved(partition.get().topic()),partition.get().partition()));
        }
        return true;
    }

    /** The frontier of a window witness; a window over a partition reads the offsets of that partition. */
    private long frontier(Evidence evidence, String witness, String missing) {
        StateSnapshot snapshot = evidence.witness(witness);
        if (partition.isPresent() && (!(snapshot.query() instanceof StateQuery.PartitionOffsets p) || !p.partitions().contains(partition.get()))) {
            throw new AssertionEvidenceException("wrong partition witness");
        }
        return snapshot.frontier().orElseThrow(()->new AssertionEvidenceException(missing));
    }

    @Override
    public AssertionResult evaluate(Evidence evidence) {
        List<ScenarioEvent> trace = evidence.trace();
        Map<RequestId, KafkaApiKey> apis = ResponseReading.apis(trace);
        long frontier = afterWitness.isEmpty()?0:frontier(evidence,afterWitness,"missing count frontier");
        long end=throughWitness.isEmpty()?trace.size():frontier(evidence,throughWitness,"missing closing count frontier");
        if(frontier<0 || frontier>end || end>trace.size()) throw new AssertionEvidenceException("invalid count frontier");
        long count = 0;
        long undecided = 0;
        if (!namedTopic.isEmpty() || partition.isPresent()) {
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
                    // what the response reports of the error filtered for: shown, shown absent, or not reported (null)
                    Boolean carries = error.isPresent() ? ResponseReading.carries(response, error.get()) : Boolean.TRUE;
                    if (of == null) {
                        // an answer to a request the trace never observed belongs to no API; it matters unless it is shown not to report the error
                        if (!Boolean.FALSE.equals(carries)) unknown.add(response.requestId());
                    } else if (of.equals(api)) {
                        if(!namedTopic.isEmpty()) {
                            var request=requests.get(response.requestId());
                            if(request==null || request.responseAttributionUnknown() || request.sequence()>=response.sequence()) throw new AssertionEvidenceException("ambiguous named topic response attribution");
                            if(!selects(request)) continue;
                            if(!answered.add(response.requestId())) throw new AssertionEvidenceException("duplicate named topic response");
                        }
                        if (carries == null) undecided++;
                        else if (carries) count++;
                    }
                }
            }
            if (!unknown.isEmpty()) {
                throw new AssertionEvidenceException("a response answers request " + unknown.iterator().next().value()
                        + ", which the trace never observed, so it cannot be attributed to an API and the count is not decided");
            }
        }
        long most = count + undecided;
        if (count > highest() || most < lowest()) {
            return AssertionResult.fail(name(), "the trace holds " + (undecided == 0 ? String.valueOf(count) : count + " to " + most) + ", not " + words());
        }
        if (count >= lowest() && most <= highest()) return AssertionResult.pass(name());
        throw new AssertionEvidenceException(undecided + " response(s) of API " + api.value() + " did not report their errors completely, so whether "
                + error.map(code -> "error " + code.value()).orElse("the count") + " is counted " + count + " to " + most + " times, which the claim (" + words() + ") does not settle, is not proved");
    }

    private String words() {
        return atMost.isPresent() ? "between " + expected + " and " + atMost.getAsLong() : comparison.words() + " " + expected;
    }

    /** Value equality: two oracles with the same parameters make the same judgement. */
    @Override public boolean equals(Object other) {
        return other instanceof CountOracle that && Objects.equals(api, that.api) && Objects.equals(target, that.target) && Objects.equals(comparison, that.comparison) && expected == that.expected && Objects.equals(atMost, that.atMost) && Objects.equals(afterWitness, that.afterWitness) && Objects.equals(throughWitness, that.throughWitness) && Objects.equals(namedTopic, that.namedTopic) && Objects.equals(partition, that.partition) && Objects.equals(error, that.error);
    }

    @Override public int hashCode() { return Objects.hash(api, target, comparison, expected, atMost, afterWitness, throughWitness, namedTopic, partition, error); }
}
