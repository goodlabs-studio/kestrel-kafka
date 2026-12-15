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
/** Bind client epochs to independent topology, and require complete exact-v4 successful leader traffic in the measured window. */
public record LeaderEpochHistoryOracle(String actor,TopicPartition partition,ActionRef beforeCapture,ActionRef afterCapture,String before,String after,String through,int broker,int requests) implements EvidenceAssertion, ActionReferences {
    @Override public List<ActionRef> references(){return List.of(beforeCapture,afterCapture);}
    @Override public List<ActionRef> inPlanOrder(){return List.of(beforeCapture,afterCapture);}
    public LeaderEpochHistoryOracle {Objects.requireNonNull(partition);if(actor.isBlank() || before.isBlank() || after.isBlank() || through.isBlank() || Set.of(before,after,through).size()!=3 || broker<0 || requests<1 || requests>256)throw new IllegalArgumentException("invalid epoch history oracle");}
    @Override public String name(){return "leader epoch history "+partition;}
    @Override public boolean requiresWorkload(){return true;}
    @Override public List<WitnessRequirement> witnesses(){return List.of(before,after,through).stream().map(n->new WitnessRequirement(n,"topology",ConsistencyGuarantee.AT_LEAST_FRONTIER)).toList();}
    @Override public Set<CapabilityRequirement> requires(){var c=new HashSet<>(EvidenceAssertion.super.requires());c.add(new CapabilityRequirement(new CapabilityId("state.field.topology.leader-epoch")));for(var id:List.of(ObservationCapabilities.REQUEST_OBSERVED,ObservationCapabilities.RESPONSE_WRITTEN,ObservationCapabilities.RESPONSE_ERRORS))c.add(new CapabilityRequirement(id));return Set.copyOf(c);}
    private int epoch(FetchContinuityEvidence.Boundary b){return b.topic().partitions().stream().filter(p->p.partition()==partition.partition()).findFirst().orElseThrow().leaderEpoch().orElseThrow(()->new AssertionEvidenceException("missing independent leader epoch"));}
    @Override public AssertionResult evaluate(Evidence e){
        var a=FetchContinuityEvidence.boundary(e,before,partition,broker);var b=FetchContinuityEvidence.boundary(e,after,partition,broker);var c=FetchContinuityEvidence.boundary(e,through,partition,broker);FetchContinuityEvidence.order(e,a,b);FetchContinuityEvidence.order(e,b,c);
        var report=e.workload(LeaderEpochReport.class);var first=report.capture(actor,beforeCapture);var last=report.capture(actor,afterCapture);
        if(!a.topic().topicId().equals(b.topic().topicId()) || !a.topic().topicId().equals(c.topic().topicId()) || !first.topic().equals(partition.topic()) || !last.topic().equals(partition.topic()) || first.partition()!=partition.partition() || last.partition()!=partition.partition() || first.broker()!=broker || last.broker()!=broker || !first.topicId().equals(a.topic().topicId()) || !last.topicId().equals(b.topic().topicId()) || first.epoch()!=epoch(a) || last.epoch()!=epoch(b) || (long)last.epoch()!=1L+first.epoch() || epoch(c)!=last.epoch())return fail("client epoch or independent topology differs");
        var target=new PartitionReference(new TopicReference.Resolved(partition.topic()),partition.partition());var selected=new HashSet<RequestId>();
        for(var event:e.trace())if(event instanceof ScenarioEvent.RequestObserved r && r.api().value()==23 && r.sequence()>b.frontier() && r.sequence()<=c.frontier()){
            if(r.partitionsTruncated() || r.responseAttributionUnknown() || !r.partitions().equals(List.of(target)) || r.version()!=4 || r.broker()!=broker || !selected.add(r.requestId()))return fail("incorrect or ambiguous epoch request");
            var responses=e.trace().stream().filter(ScenarioEvent.ResponseWritten.class::isInstance).map(ScenarioEvent.ResponseWritten.class::cast).filter(x->x.requestId().equals(r.requestId()) && x.sequence()>r.sequence() && x.sequence()<=c.frontier()).toList();
            if(responses.size()!=1)return fail("epoch request lacks attributable answer");var entities=responses.get(0).errors().flatMap(ResponseErrors::completeEntities).orElseThrow(()->new AssertionEvidenceException("missing epoch response entities"));
            if(entities.size()!=1 || !entities.get(0).entity().equals(new ResponseErrors.Entity.Partition(target)) || entities.get(0).group().isPresent() || entities.get(0).error().value()!=0)return fail("wrong epoch response");
        }
        return selected.size()>=requests?AssertionResult.pass(name()):fail("insufficient exact epoch requests");
    }
    private AssertionResult fail(String why){return AssertionResult.fail(name(),why);}
}
