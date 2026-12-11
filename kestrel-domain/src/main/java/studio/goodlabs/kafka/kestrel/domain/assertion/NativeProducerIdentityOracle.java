// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.capability.*;
import studio.goodlabs.kafka.kestrel.domain.event.*;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.state.*;

/** Compare one native producer's reported identity with a bounded, isolated transaction's exact backend batch sequence. */
public record NativeProducerIdentityOracle(TopicPartition partition,String transactionalId,String actor,ActionRef action,
                                           String before,String after,int batchCount) implements EvidenceAssertion, ActionReferences {
    @Override public List<ActionRef> references(){return List.of(action);}
    public NativeProducerIdentityOracle {
        Objects.requireNonNull(partition);
        if(transactionalId.isBlank() || actor.isBlank() || before.isBlank() || after.isBlank() || before.equals(after) || batchCount<1 || batchCount>256) throw new IllegalArgumentException("invalid native identity assertion");
    }
    @Override public String name(){return "native producer identity "+actor+" "+partition;}
    @Override public boolean requiresWorkload(){return true;}
    @Override public List<WitnessRequirement> witnesses(){return List.of(before,after).stream().map(n->new WitnessRequirement(n,"partition-offsets",ConsistencyGuarantee.AT_LEAST_FRONTIER)).toList();}
    @Override public Set<CapabilityRequirement> requires(){var c=new LinkedHashSet<>(EvidenceAssertion.super.requires());c.add(new CapabilityRequirement(ObservationCapabilities.REQUEST_OBSERVED));c.add(new CapabilityRequirement(ObservationCapabilities.PRODUCER_IDENTITY));return Set.copyOf(c);}
    private long frontier(Evidence e,String n){var w=e.witness(n);if(!(w.query() instanceof StateQuery.PartitionOffsets p) || !p.partitions().contains(partition) || !(w.answer() instanceof StateAnswer.Present present) || !(present.value() instanceof StateValue.PartitionOffsetsValue offsets) || !offsets.offsets().containsKey(partition))throw new AssertionEvidenceException("wrong partition witness");return w.frontier().orElseThrow(()->new AssertionEvidenceException("missing frontier"));}
    @Override public AssertionResult evaluate(Evidence e){
        var client=e.workload(NativeProducerIdentityReport.class).require(actor,action);
        long lo=frontier(e,before),hi=frontier(e,after);
        if(lo>hi || hi>e.trace().size())throw new AssertionEvidenceException("invalid native identity frontier");
        var target=new PartitionReference(new TopicReference.Resolved(partition.topic()),partition.partition());
        var seen=new HashSet<RequestId>();int sequence=0;
        for(var event:e.trace())if(event instanceof ScenarioEvent.RequestObserved r && r.api().value()==0 && r.sequence()>lo && r.sequence()<=hi){
            if(r.partitionsTruncated() || r.partitions().stream().anyMatch(p->p.topic() instanceof TopicReference.Unresolved))throw new AssertionEvidenceException("incomplete Produce partition attribution");
            if(!r.partitions().contains(target))continue;
            if(!seen.add(r.requestId()) || r.responseAttributionUnknown())throw new AssertionEvidenceException("ambiguous Produce attribution");
            var identity=r.producer().orElseThrow(()->new AssertionEvidenceException("missing Produce identity"));
            var batches=identity.completeBatches().orElseThrow(()->new AssertionEvidenceException("truncated Produce batches"));
            if(!identity.transactionalId().filter(transactionalId::equals).isPresent() || identity.producerId()!=client.producerId() || identity.producerEpoch()!=client.producerEpoch() || batches.size()!=1 || !batches.get(0).partition().equals(target) || batches.get(0).baseSequence()!=sequence || r.partitions().size()!=1) return AssertionResult.fail(name(),"unexpected identity, partition or sequence at batch "+sequence);
            sequence++;
        }
        return sequence==batchCount?AssertionResult.pass(name()):AssertionResult.fail(name(),"observed "+sequence+" batches, expected "+batchCount);
    }
}
