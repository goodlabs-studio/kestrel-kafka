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
import studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee;
/** A scoped rejection of an established incremental Fetch and a later request for the moved partition on its successor. */
public record FetchSessionMoveOracle(TopicPartition partition,int oldBroker,int newBroker,String before,String after,String through,RuleId rule) implements EvidenceAssertion {
    public FetchSessionMoveOracle {Objects.requireNonNull(partition);Objects.requireNonNull(rule);if(oldBroker<0 || newBroker<0 || oldBroker==newBroker || before.isBlank() || after.isBlank() || Set.of(before,after,through).size()!=3 || through.isBlank())throw new IllegalArgumentException("invalid incremental leader move");}
    @Override public String name(){return "incremental Fetch recovery after leader move "+partition;}
    @Override public List<WitnessRequirement> witnesses(){return List.of(before,after,through).stream().map(n->new WitnessRequirement(n,"topology",ConsistencyGuarantee.AT_LEAST_FRONTIER)).toList();}
    @Override public Set<CapabilityRequirement> requires(){var c=new HashSet<>(EvidenceAssertion.super.requires());for(var id:List.of(ObservationCapabilities.REQUEST_OBSERVED,ObservationCapabilities.FETCH_SESSION,ObservationCapabilities.REQUEST_CONNECTION,ObservationCapabilities.RULE_ARMED,ObservationCapabilities.FAULT_APPLIED,ObservationCapabilities.RESPONSE_WRITTEN,ObservationCapabilities.RESPONSE_ERRORS))c.add(new CapabilityRequirement(id));return Set.copyOf(c);}
    @Override public AssertionResult evaluate(Evidence e){
        var lo=FetchContinuityEvidence.boundary(e,before,partition,oldBroker);var hi=FetchContinuityEvidence.boundary(e,after,partition,newBroker);FetchContinuityEvidence.order(e,lo,hi);var end=FetchContinuityEvidence.boundary(e,through,partition,newBroker);FetchContinuityEvidence.order(e,hi,end);
        if(!lo.topic().topicId().equals(hi.topic().topicId()) || !hi.topic().equals(end.topic()))return fail("topic incarnation changed");
        // Other partitions must stay on their original leaders; only the declared partition moves.
        if(lo.topic().partitions().size()!=hi.topic().partitions().size() || lo.topic().partitions().stream().filter(p->p.partition()!=partition.partition()).anyMatch(p->hi.topic().partitions().stream().noneMatch(q->q.partition()==p.partition() && q.leader()==p.leader())))return fail("unrelated partition moved");
        var requests=FetchContinuityEvidence.fetches(e,end.frontier());
        var arms=e.trace().stream().filter(ScenarioEvent.RuleArmed.class::isInstance).map(ScenarioEvent.RuleArmed.class::cast).filter(a->a.ruleId().equals(rule)).toList();
        var applied=e.trace().stream().filter(ScenarioEvent.FaultApplied.class::isInstance).map(ScenarioEvent.FaultApplied.class::cast).filter(a->a.ruleId().equals(rule)).toList();
        if(arms.size()!=1 || applied.size()!=1)return fail("missing single arm/application");
        var a=applied.get(0);var armed=arms.get(0);
        var r=requests.stream().filter(q->q.requestId().equals(a.requestId())).findFirst();
        if(r.isEmpty() || a.phase()!=RequestPhase.BEFORE_APPLY || armed.sequence()<=lo.frontier() || (r.get().sequence()<=armed.sequence() && answeredBefore(e,r.get(),armed.sequence())) || a.sequence()<=r.get().sequence() || r.get().broker()!=oldBroker || !establishedBefore(requests,r.get(),lo.frontier(),new PartitionReference(new TopicReference.Resolved(partition.topic()),partition.partition())))return fail("fault did not affect an established incremental Fetch on the old broker");
        var target=new PartitionReference(new TopicReference.Resolved(partition.topic()),partition.partition());
        var responses=e.trace().stream().filter(ScenarioEvent.ResponseWritten.class::isInstance).map(ScenarioEvent.ResponseWritten.class::cast).filter(q->q.requestId().equals(a.requestId()) && q.sequence()<=end.frontier()).toList();
        if(responses.size()!=1 || responses.get(0).sequence()<=a.sequence())return fail("missing attributable response to rejected Fetch");
        // The injected answer of an incremental Fetch carries its error in the envelope: the response names no partition entity (an incremental answer lists
        // only changed partitions), so the rule's own error code is the attribution, and the partition is bound by the established session and the topology witnesses.
        if(responses.get(0).error().map(c->c.value()!=6).orElse(true))return fail("rejected Fetch response does not carry the not-leader error");
        if(responses.get(0).errors().flatMap(ResponseErrors::completeEntities).stream().flatMap(List::stream).anyMatch(x->x.group().isEmpty() && x.entity().equals(new ResponseErrors.Entity.Partition(target)) && x.error().value()!=6 && x.error().value()!=0))return fail("rejected Fetch response reports another error for the moved partition");
        if(requests.stream().noneMatch(q->q.sequence()>hi.frontier() && q.broker()==newBroker && q.partitions().contains(target)))return fail("no successor request for moved partition after witnessed transition");
        return AssertionResult.pass(name());
    }
    /**
     * The rejected request belongs to an established incremental session: either an earlier incremental request of the same session on the same
     * connection preceded the witness, or the rejected request is itself the first incremental one (observed before the witness, so the session was in
     * use before the fault could act) and an initial request on the same connection created the session.
     */
    private static boolean establishedBefore(List<ScenarioEvent.RequestObserved> requests,ScenarioEvent.RequestObserved r,long frontier,PartitionReference target){
        if(!FetchSessionEvidence.incremental(r) || r.connection().isEmpty() || r.responseAttributionUnknown())return false;
        // A named partition in a prior incremental request is positive membership evidence; a full request is
        // a premise only on this connection, before the witnessed established session. Do not infer membership
        // from topology alone or from an unrelated session. The forgotten count has no entity identities.
        var sameConnection=requests.stream().filter(q->q.sequence()<r.sequence() && q.broker()==r.broker() && q.connection().equals(r.connection())).toList();
        long lastFull=sameConnection.stream().filter(FetchSessionEvidence::fullFetch).mapToLong(ScenarioEvent.RequestObserved::sequence).max().orElse(0);
        var prior=sameConnection.stream().filter(q->q.sequence()>=lastFull && q.sequence()<=frontier && FetchContinuityEvidence.sameSession(q,r)).toList();
        boolean established=!prior.isEmpty() || r.sequence()<=frontier && sameConnection.stream().anyMatch(q->q.sequence()==lastFull && FetchSessionEvidence.initial(q) && !q.responseAttributionUnknown());
        if(!established || r.fetchSession().orElseThrow().forgottenPartitions()!=0)return false;
        long named=prior.stream().filter(q->q.partitions().contains(target)).mapToLong(ScenarioEvent.RequestObserved::sequence).max().orElse(0);
        if(named==0)named=sameConnection.stream().filter(q->q.sequence()==lastFull && q.sequence()<=frontier && FetchSessionEvidence.initial(q) && !q.responseAttributionUnknown() && q.partitions().contains(target)).mapToLong(ScenarioEvent.RequestObserved::sequence).max().orElse(0);
        if(named==0)return false;
        final long membership=named;
        return sameConnection.stream().filter(q->q.sequence()>=membership).allMatch(q->!q.responseAttributionUnknown() && q.fetchSession().orElseThrow().forgottenPartitions()==0 && (q.sequence()==lastFull || FetchContinuityEvidence.sameSession(q,r)));
    }
    /** A request that was already answered when the rule was armed cannot have been rejected by it; one still parked is the pending long poll the rule explicitly took. */
    private static boolean answeredBefore(Evidence e,ScenarioEvent.RequestObserved request,long armedSequence){
        return e.trace().stream().anyMatch(x->x instanceof ScenarioEvent.ResponseWritten w && w.requestId().equals(request.requestId()) && w.sequence()<armedSequence);
    }
    private AssertionResult fail(String why){return AssertionResult.fail(name(),why);}
}
