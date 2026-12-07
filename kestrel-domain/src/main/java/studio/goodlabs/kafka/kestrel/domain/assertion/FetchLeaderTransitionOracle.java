// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package studio.goodlabs.kafka.kestrel.domain.assertion;

import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.capability.*;
import studio.goodlabs.kafka.kestrel.domain.event.*;
import studio.goodlabs.kafka.kestrel.domain.fault.*;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.state.*;

/** An isolated native Fetch stream across a witnessed leader change. A broker's first
 * Fetch must be a new session when requested. A retained response is correlated by
 * identity, never inferred from an absence on a live observation prefix. */
public record FetchLeaderTransitionOracle(TopicPartition partition, int oldBroker, int newBroker,
        String before, String after, boolean requireFreshSuccessor, Optional<RuleId> heldResponse) implements EvidenceAssertion {
    public FetchLeaderTransitionOracle {
        Objects.requireNonNull(partition); Objects.requireNonNull(before); Objects.requireNonNull(after); Objects.requireNonNull(heldResponse);
        if(oldBroker<0 || newBroker<0 || oldBroker==newBroker || before.isBlank() || after.isBlank() || before.equals(after))
            throw new IllegalArgumentException("invalid Fetch leader transition");
    }
    @Override public String name(){return "Fetch leader transition "+partition+" "+oldBroker+" -> "+newBroker;}
    @Override public List<WitnessRequirement> witnesses(){return List.of(before,after).stream().map(n->new WitnessRequirement(n,"topology",ConsistencyGuarantee.AT_LEAST_FRONTIER)).toList();}
    @Override public Set<CapabilityRequirement> requires(){
        var c=new HashSet<>(EvidenceAssertion.super.requires());
        for(var x:List.of(ObservationCapabilities.REQUEST_OBSERVED,ObservationCapabilities.FETCH_SESSION)) c.add(new CapabilityRequirement(x));
        if(heldResponse.isPresent())for(var x:List.of(ObservationCapabilities.RULE_ARMED,ObservationCapabilities.FAULT_APPLIED,ObservationCapabilities.RESPONSE_WITHHELD,ObservationCapabilities.RESPONSE_RELEASED,ObservationCapabilities.RESPONSE_WRITTEN))c.add(new CapabilityRequirement(x));
        return Set.copyOf(c);
    }
    private record Route(long frontier,String topicId) {}
    private Route route(Evidence e,String name,int broker){
        var snapshot=e.witness(name);
        if(!(snapshot.query() instanceof StateQuery.Topology query) || !query.topics().contains(partition.topic())
                || !(snapshot.answer() instanceof StateAnswer.Present present) || !(present.value() instanceof StateValue.TopologyValue topology)
                || !snapshot.guarantee().satisfies(ConsistencyGuarantee.AT_LEAST_FRONTIER))
            throw new AssertionEvidenceException("missing ordered topology for "+name);
        var topics=topology.topics().stream().filter(t->t.exists() && t.topic().equals(partition.topic())).toList();
        if(topics.size()!=1 || !topology.brokers().contains(broker))throw new AssertionEvidenceException("missing topic or broker at "+name);
        var leaders=topics.get(0).partitions().stream().filter(p->p.partition()==partition.partition()).toList();
        if(leaders.size()!=1 || leaders.get(0).leader()!=broker)throw new AssertionEvidenceException("unexpected leader at "+name);
        return new Route(snapshot.frontier().orElseThrow(()->new AssertionEvidenceException("missing topology frontier")),topics.get(0).topicId());
    }
    @Override public AssertionResult evaluate(Evidence e){
        var old=route(e,before,oldBroker);var moved=route(e,after,newBroker);
        long lo=old.frontier(),hi=moved.frontier();
        if(!old.topicId().equals(moved.topicId()))return fail("topic incarnation changed");
        if(lo>hi || hi>e.trace().size())throw new AssertionEvidenceException("invalid transition frontiers");
        var requests=e.trace().stream().filter(ScenarioEvent.RequestObserved.class::isInstance).map(ScenarioEvent.RequestObserved.class::cast).filter(r->r.api().value()==1).toList();
        var target=new PartitionReference(new TopicReference.Resolved(partition.topic()),partition.partition());
        var byId=new HashMap<RequestId,ScenarioEvent.RequestObserved>();
        for(var r:requests)if(r.version()<7 || r.fetchSession().isEmpty() || r.partitionsTruncated() || r.partitions().stream().anyMatch(p->!p.equals(target)) || byId.put(r.requestId(),r)!=null || (r.broker()!=oldBroker && r.broker()!=newBroker))return fail("missing or ambiguous Fetch identity/session evidence");
        if(requests.isEmpty() || requests.get(0).broker()!=oldBroker || !FetchSessionEvidence.initial(requests.get(0)) || !requests.get(0).partitions().contains(target)
                || requests.stream().noneMatch(r->r.broker()==oldBroker && r.sequence()<=lo && FetchSessionEvidence.incremental(r)))return fail("old leader session was not established before the move");
        var successor=requests.stream().filter(r->r.broker()==newBroker).findFirst();
        if(successor.isEmpty() || successor.get().sequence()<=lo)return fail("successor Fetch absent or preceded the old-leader boundary");
        if(requireFreshSuccessor && (!FetchSessionEvidence.initial(successor.get()) || !successor.get().partitions().contains(target)))return fail("first successor Fetch reused a session identity");
        if(heldResponse.isPresent()){
            var rule=heldResponse.orElseThrow();
            var armed=e.trace().stream().filter(ScenarioEvent.RuleArmed.class::isInstance).map(ScenarioEvent.RuleArmed.class::cast).filter(r->r.ruleId().equals(rule)).toList();
            var applied=e.trace().stream().filter(ScenarioEvent.FaultApplied.class::isInstance).map(ScenarioEvent.FaultApplied.class::cast).filter(r->r.ruleId().equals(rule)).toList();
            var withheld=e.trace().stream().filter(ScenarioEvent.ResponseWithheld.class::isInstance).map(ScenarioEvent.ResponseWithheld.class::cast).filter(r->r.ruleId().equals(rule)).toList();
            if(armed.size()!=1 || applied.size()!=1 || withheld.size()!=1)return fail("expected one actual response hold");
            var a=applied.get(0); var w=withheld.get(0); var r=byId.get(a.requestId());
            if(r==null || r.broker()!=oldBroker || r.responseAttributionUnknown() || !FetchSessionEvidence.incremental(r)
                    || a.phase()!=RequestPhase.BEFORE_SEND || r.sequence()<=armed.get(0).sequence() || r.sequence()>=a.sequence() || a.sequence()>lo
                    || !w.requestId().equals(a.requestId()) || w.sequence()<=a.sequence() || w.sequence()>lo || !w.causedBy().equals(Optional.of(a.eventId())))return fail("hold was not an attributable incremental Fetch across the move");
            var releases=e.trace().stream().filter(ScenarioEvent.ResponseReleased.class::isInstance).map(ScenarioEvent.ResponseReleased.class::cast).filter(x->x.holdId().equals(w.holdId())).toList();
            if(releases.size()!=1)return fail("expected one hold resolution");
            var release=releases.get(0);
            if(!release.requestId().equals(w.requestId()) || !release.causedBy().equals(Optional.of(w.eventId())) || release.sequence()<=hi || release.state()!=HoldState.RELEASED || release.cause()!=HoldCause.RELEASE_REQUESTED)return fail("held response was not released after the witnessed move");
            var writes=e.trace().stream().filter(ScenarioEvent.ResponseWritten.class::isInstance).map(ScenarioEvent.ResponseWritten.class::cast).filter(x->x.requestId().equals(r.requestId())).toList();
            if(writes.size()!=1 || writes.get(0).sequence()<=release.sequence())return fail("held response lacks one attributable write after release");
            if(requests.stream().noneMatch(x->x.broker()==newBroker && x.sequence()>release.sequence()))return fail("no successor Fetch after release");
        }
        return AssertionResult.pass(name());
    }
    private AssertionResult fail(String detail){return AssertionResult.fail(name(),detail);}
}
