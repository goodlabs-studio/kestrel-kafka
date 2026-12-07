// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.capability.*;
import studio.goodlabs.kafka.kestrel.domain.event.*;
import studio.goodlabs.kafka.kestrel.domain.kafka.*;
import studio.goodlabs.kafka.kestrel.domain.state.*;

/** Every selected batch uses the declared codec; a stale-leader failure is followed by a
 * successful retry of the same idempotent batch, and repeated sequences never change identity. */
public record CompressionRetryOracle(TopicPartition partition,String before,String after,int codec,int oldBroker) implements EvidenceAssertion {
    public CompressionRetryOracle { Objects.requireNonNull(partition); if(before.isBlank() || after.isBlank() || before.equals(after) || codec<1 || codec>4 || oldBroker<0) throw new IllegalArgumentException("invalid compression retry"); }
    @Override public String name(){return "compressed retries for "+partition;}
    @Override public List<WitnessRequirement> witnesses(){return List.of(before,after).stream().map(n->new WitnessRequirement(n,"partition-offsets",ConsistencyGuarantee.AT_LEAST_FRONTIER)).toList();}
    @Override public Set<CapabilityRequirement> requires(){var r=new LinkedHashSet<>(EvidenceAssertion.super.requires());for(var c:List.of(ObservationCapabilities.REQUEST_OBSERVED,ObservationCapabilities.PRODUCER_IDENTITY,ObservationCapabilities.PRODUCE_COMPRESSION,ObservationCapabilities.RESPONSE_WRITTEN,ObservationCapabilities.RESPONSE_ERRORS))r.add(new CapabilityRequirement(c));return Set.copyOf(r);}
    @Override public AssertionResult evaluate(Evidence e){
        long lo=GroupTrafficOracle.frontier(e,before),hi=GroupTrafficOracle.frontier(e,after);
        if(lo>hi || hi>e.trace().size())throw new AssertionEvidenceException("invalid compression window");
        var target=new PartitionReference(new TopicReference.Resolved(partition.topic()),partition.partition());
        var requests=new HashMap<RequestId,ScenarioEvent.RequestObserved>();var answered=new HashSet<RequestId>();var identities=new HashMap<Integer,ProducerIdentity>();var failed=new HashSet<ProducerIdentity>(); boolean recovered=false;
        for(var event:e.trace()) {
            if(event.sequence()<=lo || event.sequence()>hi)continue;
            if(event instanceof ScenarioEvent.RequestObserved r && r.api().value()==0){
                if(r.partitionsTruncated() || r.partitions().stream().anyMatch(p->p.topic() instanceof TopicReference.Unresolved))throw new AssertionEvidenceException("incomplete Produce partition attribution");
                if(!r.partitions().contains(target))continue;
                var id=r.producer().orElseThrow(()->new AssertionEvidenceException("missing producer identity"));
                var codecs=r.details().produceCompression().flatMap(ProduceCompression::completeBatches).orElseThrow(()->new AssertionEvidenceException("missing compression evidence"));
                if(r.responseAttributionUnknown() || !id.declared() || id.completeBatches().isEmpty() || id.batches().size()!=1 || !id.batches().get(0).partition().equals(target) || codecs.size()!=1 || !codecs.get(0).partition().equals(target))throw new AssertionEvidenceException("ambiguous batch evidence");
                if(codecs.get(0).codec()!=codec)return AssertionResult.fail(name(),"wrong batch codec");
                var previous=identities.putIfAbsent(id.batches().get(0).baseSequence(),id);
                if(previous!=null&&!previous.equals(id))return AssertionResult.fail(name(),"retry changed batch identity");
                if(requests.put(r.requestId(),r)!=null)throw new AssertionEvidenceException("duplicate request identity");
            } else if(event instanceof ScenarioEvent.ResponseWritten r && requests.containsKey(r.requestId())) {
                var req=requests.get(r.requestId());var id=req.producer().orElseThrow();var errors=r.errors().orElseThrow(()->new AssertionEvidenceException("missing response errors"));
                if(errors.entitiesTruncated() || !answered.add(r.requestId()) || r.sequence()<=req.sequence())throw new AssertionEvidenceException("truncated response");
                int code=errors.errorFor(target).orElseThrow(()->new AssertionEvidenceException("missing partition response")).value();
                if(code==6&&req.broker()==oldBroker)failed.add(id);
                if(code==0&&req.broker()!=oldBroker&&failed.contains(id))recovered=true;
            }
        }
        return recovered?AssertionResult.pass(name()):AssertionResult.fail(name(),"no successful identical compressed retry after stale-leader failure");
    }
}
