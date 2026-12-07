// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.capability.*;
import studio.goodlabs.kafka.kestrel.domain.event.*;
import studio.goodlabs.kafka.kestrel.domain.fault.*;
import studio.goodlabs.kafka.kestrel.domain.kafka.*;
/** One exact applied fault must resolve to its own attributable partition response or to a lost withheld answer. */
public record FaultResultOracle(RuleId rule,KafkaApiKey api,RequestPhase phase,Optional<TopicPartition> partition,OptionalInt code) implements EvidenceAssertion {
    public FaultResultOracle {Objects.requireNonNull(rule);Objects.requireNonNull(api);Objects.requireNonNull(phase);Objects.requireNonNull(partition);Objects.requireNonNull(code);if(partition.isPresent()!=code.isPresent() || code.orElse(0)<0 || code.orElse(0)>Short.MAX_VALUE || code.isEmpty() && phase!=RequestPhase.BEFORE_SEND)throw new IllegalArgumentException("invalid fault result");}
    @Override public String name(){return "correlated fault result "+rule.value();}
    @Override public List<WitnessRequirement> witnesses(){return List.of();}
    @Override public Set<CapabilityRequirement> requires(){var r=new HashSet<>(EvidenceAssertion.super.requires());for(var c:List.of(ObservationCapabilities.REQUEST_OBSERVED,ObservationCapabilities.FAULT_APPLIED,ObservationCapabilities.RESPONSE_WRITTEN))r.add(new CapabilityRequirement(c));if(code.isPresent())r.add(new CapabilityRequirement(ObservationCapabilities.RESPONSE_ERRORS));else for(var c:List.of(ObservationCapabilities.RESPONSE_WITHHELD,ObservationCapabilities.RESPONSE_RELEASED))r.add(new CapabilityRequirement(c));return Set.copyOf(r);}
    @Override public AssertionResult evaluate(Evidence e){
        var applied=e.trace().stream().filter(ScenarioEvent.FaultApplied.class::isInstance).map(ScenarioEvent.FaultApplied.class::cast).filter(f->f.ruleId().equals(rule)).toList();if(applied.size()!=1)return fail("expected one application");var f=applied.get(0);
        var requests=e.trace().stream().filter(ScenarioEvent.RequestObserved.class::isInstance).map(ScenarioEvent.RequestObserved.class::cast).filter(r->r.requestId().equals(f.requestId())).toList();
        if(requests.size()!=1 || requests.get(0).responseAttributionUnknown() || requests.get(0).sequence()>=f.sequence())throw new AssertionEvidenceException("missing or ambiguous fault request");var req=requests.get(0);if(!req.api().equals(api) || f.phase()!=phase)return fail("wrong API or phase");
        var responses=e.trace().stream().filter(ScenarioEvent.ResponseWritten.class::isInstance).map(ScenarioEvent.ResponseWritten.class::cast).filter(r->r.requestId().equals(f.requestId())).toList();
        if(code.isPresent()){
            if(responses.size()!=1 || responses.get(0).sequence()<=f.sequence())return fail("fault has no unique subsequent response");var errors=responses.get(0).errors().orElseThrow(()->new AssertionEvidenceException("missing fault response codes"));var p=partition.orElseThrow();var target=new PartitionReference(new TopicReference.Resolved(p.topic()),p.partition());
            if(errors.completeEntities().isEmpty())throw new AssertionEvidenceException("truncated fault response");var matches=errors.entities().stream().filter(x->x.group().isEmpty() && x.entity().equals(new ResponseErrors.Entity.Partition(target))).toList();
            return matches.size()==1 && matches.get(0).error().value()==code.getAsInt() && errors.topLevel().map(x->x.value()==0).orElse(true)?AssertionResult.pass(name()):fail("wrong correlated response code");
        }
        if(!f.actionKind().equals("withhold-response") || !responses.isEmpty())return fail("held response was written or wrong action");
        var holds=e.trace().stream().filter(ScenarioEvent.ResponseWithheld.class::isInstance).map(ScenarioEvent.ResponseWithheld.class::cast).filter(h->h.ruleId().equals(rule)).toList();
        if(holds.size()!=1 || !holds.get(0).requestId().equals(f.requestId()) || holds.get(0).sequence()<=f.sequence())return fail("missing unique correlated hold");var h=holds.get(0);
        var release=e.trace().stream().filter(ScenarioEvent.ResponseReleased.class::isInstance).map(ScenarioEvent.ResponseReleased.class::cast).filter(r->r.holdId().equals(h.holdId())).toList();
        return release.size()==1 && release.get(0).requestId().equals(h.requestId()) && release.get(0).sequence()>h.sequence() && release.get(0).state()==HoldState.DISCARDED && release.get(0).cause()==HoldCause.CONNECTION_LOST?AssertionResult.pass(name()):fail("held answer did not die with connection");
    }
    private AssertionResult fail(String why){return AssertionResult.fail(name(),why);}
}
