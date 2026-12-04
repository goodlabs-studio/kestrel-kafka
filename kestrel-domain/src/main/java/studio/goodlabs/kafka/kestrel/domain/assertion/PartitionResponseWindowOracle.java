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

/** A request is admitted in a witnessed window; its attributable response may arrive later.
 * Response partition identity, not the request's incremental Fetch partition list, is decisive.
 * A completed trace is required by the evidence evaluator. */
public record PartitionResponseWindowOracle(KafkaApiKey api, TopicPartition partition,String before,String after,
        OptionalInt broker,int code,int minimum,int maximum,Optional<String> group) implements EvidenceAssertion {
    public PartitionResponseWindowOracle(KafkaApiKey api,TopicPartition partition,String before,String after,OptionalInt broker,int code,int minimum) {this(api,partition,before,after,broker,code,minimum,Integer.MAX_VALUE,Optional.empty());}
    public PartitionResponseWindowOracle(KafkaApiKey api,TopicPartition partition,String before,String after,OptionalInt broker,int code,int minimum,int maximum) {this(api,partition,before,after,broker,code,minimum,maximum,Optional.empty());}
    public PartitionResponseWindowOracle {
        Objects.requireNonNull(api); Objects.requireNonNull(partition); Objects.requireNonNull(broker); Objects.requireNonNull(group);
        if((api.value()==8)!=group.isPresent() || group.filter(String::isBlank).isPresent()) throw new IllegalArgumentException("group-scoped partition response requires OffsetCommit and a nonempty group");
        if(before.isBlank() || after.isBlank() || before.equals(after) || broker.orElse(0)<0 || code<0 || code>Short.MAX_VALUE || minimum<1 || maximum<minimum) throw new IllegalArgumentException("invalid partition response window");
    }
    @Override public String name(){return "partition response "+api.value()+" "+partition+" "+before+".."+after+" code="+code+group.map(g->" group="+g).orElse("");}
    @Override public List<WitnessRequirement> witnesses(){return List.of(before,after).stream().map(n->new WitnessRequirement(n,"partition-offsets",ConsistencyGuarantee.AT_LEAST_FRONTIER)).toList();}
    @Override public Set<CapabilityRequirement> requires(){var c=new LinkedHashSet<>(EvidenceAssertion.super.requires());for(var x:List.of(ObservationCapabilities.REQUEST_OBSERVED,ObservationCapabilities.RESPONSE_WRITTEN,ObservationCapabilities.RESPONSE_ERRORS)) c.add(new CapabilityRequirement(x));if(group.isPresent()) c.add(new CapabilityRequirement(ObservationCapabilities.GROUP_MEMBER));return Set.copyOf(c);}
    private long frontier(Evidence e,String n){var s=e.witness(n);if(!(s.query() instanceof StateQuery.PartitionOffsets p) || !p.partitions().contains(partition))throw new AssertionEvidenceException("wrong partition witness");return s.frontier().orElseThrow(()->new AssertionEvidenceException("missing frontier"));}
    @Override public AssertionResult evaluate(Evidence e){
        long lo=frontier(e,before),hi=frontier(e,after);if(lo>hi || hi>e.trace().size())throw new AssertionEvidenceException("invalid response window");
        var target=new PartitionReference(new TopicReference.Resolved(partition.topic()),partition.partition());
        var requests=new HashMap<RequestId,ScenarioEvent.RequestObserved>();var answered=new HashSet<RequestId>();int count=0;
        for(var event:e.trace()) if(event instanceof ScenarioEvent.RequestObserved r && r.api().equals(api) && r.sequence()>lo && r.sequence()<=hi && (broker.isEmpty() || r.broker()==broker.getAsInt())) {
            if(group.isPresent() && !GroupTrafficOracle.names(r,group.orElseThrow())) continue;
            if(requests.put(r.requestId(),r)!=null)throw new AssertionEvidenceException("duplicate request identity");
        }
        for(var event:e.trace())if(event instanceof ScenarioEvent.ResponseWritten r && requests.containsKey(r.requestId())){
            var req=requests.get(r.requestId());
            if(req.responseAttributionUnknown() || r.sequence()<=req.sequence() || !answered.add(r.requestId()))throw new AssertionEvidenceException("ambiguous response attribution");
            var errors=r.errors().orElseThrow(()->new AssertionEvidenceException("missing response codes"));
            var entities=errors.completeEntities().orElseThrow(()->new AssertionEvidenceException("truncated response codes"));
            var selected=entities.stream().filter(x->x.group().isEmpty() && x.entity().equals(new ResponseErrors.Entity.Partition(target))).toList();
            if(selected.size()>1)throw new AssertionEvidenceException("duplicate partition response");
            if(selected.size()==1 && errors.topLevel().map(x->x.value()==0).orElse(true) && selected.get(0).error().value()==code && (code!=0 || entities.stream().allMatch(x->x.error().value()==0)))count++;
        }
        return count>=minimum && count<=maximum?AssertionResult.pass(name()):AssertionResult.fail(name(),"only "+count+" attributable matching responses, expected "+minimum+".."+maximum);
    }
}
