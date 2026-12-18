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
/** Exact, unsplit backend request and attributable answer must equal the client receipt, entity by entity. */
public record BatchProduceOracle(String actor,ActionRef action,String before,String after,int broker,int version,int acks,Set<TopicPartition> partitions) implements EvidenceAssertion, ActionReferences {
    @Override public List<ActionRef> references(){return List.of(action);}
    public BatchProduceOracle{partitions=Set.copyOf(partitions);if(actor.isBlank() || before.isBlank() || after.isBlank() || before.equals(after) || broker<0 || version<3 || version>8 || acks!=1 && acks!=-1 || partitions.isEmpty() || partitions.size()>64)throw new IllegalArgumentException("invalid batch Produce assertion");}
    @Override public String name(){return "exact batch Produce "+actor+"/"+action;}
    @Override public boolean requiresWorkload(){return true;}
    @Override public List<WitnessRequirement> witnesses(){return List.of(before,after).stream().map(n->new WitnessRequirement(n,"partition-offsets",ConsistencyGuarantee.AT_LEAST_FRONTIER)).toList();}
    @Override public Set<CapabilityRequirement> requires(){var c=new HashSet<>(EvidenceAssertion.super.requires());for(var id:List.of(ObservationCapabilities.REQUEST_OBSERVED,ObservationCapabilities.RESPONSE_WRITTEN,ObservationCapabilities.RESPONSE_ERRORS,ObservationCapabilities.PRODUCE_ACKS))c.add(new CapabilityRequirement(id));return Set.copyOf(c);}
    private long frontier(Evidence e,String n){var s=e.witness(n);if(!(s.query() instanceof StateQuery.PartitionOffsets p) || !p.partitions().containsAll(partitions))throw new AssertionEvidenceException("wrong batch witness scope");return s.frontier().orElseThrow(()->new AssertionEvidenceException("missing batch frontier"));}
    @Override public AssertionResult evaluate(Evidence e){
        long lo=frontier(e,before),hi=frontier(e,after);if(lo>hi || hi>e.trace().size())throw new AssertionEvidenceException("invalid batch window");
        var expected=new HashMap<PartitionReference,TopicPartition>();for(var p:partitions)expected.put(new PartitionReference(new TopicReference.Resolved(p.topic()),p.partition()),p);
        ScenarioEvent.RequestObserved selected=null;
        for(var event:e.trace())if(event instanceof ScenarioEvent.RequestObserved r && r.api().value()==0 && r.sequence()>lo && r.sequence()<=hi){
            if(r.partitionsTruncated() || r.partitions().stream().anyMatch(p->p.topic() instanceof TopicReference.Unresolved))throw new AssertionEvidenceException("incomplete Produce entity attribution");
            if(Collections.disjoint(r.partitions(),expected.keySet()))continue;
            if(selected!=null || r.responseAttributionUnknown() || r.broker()!=broker || r.version()!=version || r.produceAcks().orElse(Integer.MIN_VALUE)!=acks || r.partitions().size()!=expected.size() || !new HashSet<>(r.partitions()).equals(expected.keySet()))return fail("split, duplicated, misrouted or differently encoded Produce");
            selected=r;
        }
        if(selected==null)return fail("no matching Produce");var request=selected;
        var responses=e.trace().stream().filter(ScenarioEvent.ResponseWritten.class::isInstance).map(ScenarioEvent.ResponseWritten.class::cast).filter(r->r.requestId().equals(request.requestId())).toList();
        if(responses.size()!=1 || responses.get(0).sequence()<=request.sequence() || responses.get(0).sequence()>hi)return fail("no unique attributable answer within window");
        var errors=responses.get(0).errors().orElseThrow(()->new AssertionEvidenceException("missing Produce response errors"));
        var entities=errors.completeEntities().orElseThrow(()->new AssertionEvidenceException("truncated Produce response entities"));var actual=new HashMap<TopicPartition,Integer>();
        if(errors.topLevel().isPresent())return fail("unexpected top-level Produce error");
        for(var entity:entities){if(entity.group().isPresent() || !(entity.entity() instanceof ResponseErrors.Entity.Partition p) || !expected.containsKey(p.partition()) || actual.put(expected.get(p.partition()),(int)entity.error().value())!=null)return fail("unexpected or duplicate response entity");}
        var receipt=e.workload(BatchProduceReport.class).receipt(actor,action);return actual.keySet().equals(partitions) && actual.equals(receipt.errors())?AssertionResult.pass(name()):fail("client and actual backend response disagree");
    }
    private AssertionResult fail(String why){return AssertionResult.fail(name(),why);}
}
