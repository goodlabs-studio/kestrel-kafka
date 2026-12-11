// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.capability.*;
import studio.goodlabs.kafka.kestrel.domain.event.*;
import studio.goodlabs.kafka.kestrel.domain.kafka.*;
import studio.goodlabs.kafka.kestrel.domain.state.*;
/** Exact Produce admission and response semantics, including the absence of a response for acks=0. */
public record WireAcksOracle(String actor,ActionRef action,String before,String after,TopicPartition partition,int broker,int version,int acks,boolean unavailable) implements EvidenceAssertion, ActionReferences {
    @Override public List<ActionRef> references(){return List.of(action);}
    public WireAcksOracle{Objects.requireNonNull(partition);if(actor.isBlank() || before.isBlank() || after.isBlank() || before.equals(after) || broker<0 || version<3 || version>8 || !Set.of(-1,0,1).contains(acks) || unavailable && acks!=1)throw new IllegalArgumentException("invalid acknowledgment window");}
    @Override public String name(){return "exact acknowledgments "+actor+"/"+action;}
    @Override public boolean requiresWorkload(){return true;}
    @Override public List<WitnessRequirement> witnesses(){return List.of(before,after).stream().map(n->new WitnessRequirement(n,"partition-offsets",ConsistencyGuarantee.AT_LEAST_FRONTIER)).toList();}
    @Override public Set<CapabilityRequirement> requires(){var c=new HashSet<>(EvidenceAssertion.super.requires());for(var id:List.of(ObservationCapabilities.REQUEST_OBSERVED,ObservationCapabilities.RESPONSE_WRITTEN,ObservationCapabilities.RESPONSE_ERRORS,ObservationCapabilities.PRODUCE_ACKS))c.add(new CapabilityRequirement(id));return Set.copyOf(c);}
    private long frontier(Evidence e,String n){var s=e.witness(n);if(!(s.query() instanceof StateQuery.PartitionOffsets p) || !p.partitions().contains(partition))throw new AssertionEvidenceException("wrong acknowledgment witness scope");return s.frontier().orElseThrow(()->new AssertionEvidenceException("missing acknowledgment frontier"));}
    @Override public AssertionResult evaluate(Evidence e){
        long lo=frontier(e,before),hi=frontier(e,after);if(lo>hi || hi>e.trace().size())throw new AssertionEvidenceException("invalid acknowledgment window");
        var ref=new PartitionReference(new TopicReference.Resolved(partition.topic()),partition.partition());var matches=new ArrayList<ScenarioEvent.RequestObserved>();
        for(var ev:e.trace())if(ev instanceof ScenarioEvent.RequestObserved r && r.api().value()==0 && r.sequence()>lo && r.sequence()<=hi){if(r.partitionsTruncated() || r.partitions().stream().anyMatch(p->p.topic() instanceof TopicReference.Unresolved))throw new AssertionEvidenceException("incomplete Produce attribution");if(r.partitions().contains(ref))matches.add(r);}
        var receipt=e.workload(WireAcksReport.class).receipt(actor,action);
        if(unavailable)return matches.isEmpty() && (receipt.error().orElse(0)>0 || !receipt.transport().isEmpty())?AssertionResult.pass(name()):fail("unavailable write admitted or falsely acknowledged");
        // A Produce sent after a recovery may have been refused outright (no leader yet) and sent again on a fresh socket: every
        // earlier attempt must then carry its own answer naming exactly NOT_LEADER or LEADER_NOT_AVAILABLE for the partition, so it was
        // never applied, and the last one is the single admitted write.
        if(matches.isEmpty() || !receipt.sent() || !receipt.transport().isEmpty())return fail("expected one admitted exact write");
        for(int i=0;i<matches.size()-1;i++)if(!refusedWithoutLeader(e,matches.get(i),ref,matches.get(i+1).sequence()))return fail("an earlier attempt was not a definite no-leader refusal");
        var r=matches.get(matches.size()-1);
        if(r.responseAttributionUnknown() || r.broker()!=broker || r.version()!=version || r.produceAcks().orElse(Integer.MIN_VALUE)!=acks || !r.partitions().equals(List.of(ref)))return fail("wrong acknowledgment mode, route or request scope");
        var responses=e.trace().stream().filter(ScenarioEvent.ResponseWritten.class::isInstance).map(ScenarioEvent.ResponseWritten.class::cast).filter(v->v.requestId().equals(r.requestId())).toList();
        if(acks==0)return responses.isEmpty() && receipt.error().isEmpty()?AssertionResult.pass(name()):fail("acks=0 received an answer");
        if(responses.size()!=1 || responses.get(0).sequence()<=r.sequence() || responses.get(0).sequence()>hi || receipt.error().orElse(-1)!=0)return fail("missing successful attributable answer");
        var codes=responses.get(0).errors().orElseThrow(()->new AssertionEvidenceException("missing acknowledgment response errors"));var entities=codes.completeEntities().orElseThrow(()->new AssertionEvidenceException("incomplete acknowledgment response"));
        return codes.topLevel().isEmpty() && entities.size()==1 && entities.get(0).group().isEmpty() && entities.get(0).entity() instanceof ResponseErrors.Entity.Partition p && p.partition().equals(ref) && entities.get(0).error().value()==0?AssertionResult.pass(name()):fail("wrong backend partition outcome");
    }
    private boolean refusedWithoutLeader(Evidence e,ScenarioEvent.RequestObserved attempt,PartitionReference ref,long next){
        // A NOT_LEADER refusal comes from a broker that is not the leader, so the attempt is not required to reach the broker of the admitted write.
        if(attempt.version()!=version || attempt.produceAcks().orElse(Integer.MIN_VALUE)!=acks || !attempt.partitions().equals(List.of(ref)))return false;
        var answers=e.trace().stream().filter(ScenarioEvent.ResponseWritten.class::isInstance).map(ScenarioEvent.ResponseWritten.class::cast).filter(v->v.requestId().equals(attempt.requestId())).toList();
        if(answers.size()!=1 || attempt.responseAttributionUnknown() || answers.get(0).sequence()<=attempt.sequence() || answers.get(0).sequence()>=next || answers.get(0).errors().isEmpty())return false;
        var codes=answers.get(0).errors().get();var entities=codes.completeEntities();
        return codes.topLevel().isEmpty() && entities.isPresent() && entities.get().size()==1 && entities.get().get(0).group().isEmpty() && entities.get().get(0).entity() instanceof ResponseErrors.Entity.Partition p && p.partition().equals(ref) && (entities.get().get(0).error().value()==5 || entities.get().get(0).error().value()==6);
    }
    private AssertionResult fail(String why){return AssertionResult.fail(name(),why);}
}
