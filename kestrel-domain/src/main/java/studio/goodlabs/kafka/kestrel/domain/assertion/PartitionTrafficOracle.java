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

/** Counts attributable partition requests and requires actual response codes, routes and acks.
 * A required code is existential, not a claim that every request got that code. */
public record PartitionTrafficOracle(KafkaApiKey api, TopicPartition partition, String before, String after,
        int minimum, int maximum, OptionalInt broker, boolean allAcks, Set<Integer> requiredCodes, boolean selectBroker) implements EvidenceAssertion {
    public PartitionTrafficOracle(KafkaApiKey api,TopicPartition partition,String before,String after,int minimum,int maximum,OptionalInt broker,boolean allAcks,Set<Integer> requiredCodes) { this(api,partition,before,after,minimum,maximum,broker,allAcks,requiredCodes,false); }
    public PartitionTrafficOracle {
        Objects.requireNonNull(api); Objects.requireNonNull(partition); Objects.requireNonNull(broker);
        requiredCodes=Set.copyOf(requiredCodes);
        if(selectBroker && broker.isEmpty() || before.isBlank() || after.isBlank() || before.equals(after) || minimum<0 || maximum<minimum || broker.orElse(0)<0
                || allAcks && api.value()!=0 || requiredCodes.stream().anyMatch(c->c<0 || c>Short.MAX_VALUE))
            throw new IllegalArgumentException("invalid partition traffic window");
    }
    @Override public String name() { return "partition traffic "+api.value()+" "+partition+" "+before+".."+after; }
    @Override public List<WitnessRequirement> witnesses() {return List.of(before,after).stream().map(n->new WitnessRequirement(n,"partition-offsets",ConsistencyGuarantee.AT_LEAST_FRONTIER)).toList();}
    @Override public Set<CapabilityRequirement> requires() {
        var caps=new LinkedHashSet<>(EvidenceAssertion.super.requires());
        caps.add(new CapabilityRequirement(ObservationCapabilities.REQUEST_OBSERVED));
        if(allAcks) caps.add(new CapabilityRequirement(ObservationCapabilities.PRODUCE_ACKS));
        if(!requiredCodes.isEmpty()) for(var c:List.of(ObservationCapabilities.RESPONSE_WRITTEN,ObservationCapabilities.RESPONSE_ERRORS)) caps.add(new CapabilityRequirement(c));
        return Set.copyOf(caps);
    }
    @Override public AssertionResult evaluate(Evidence evidence) {
        long lo=frontier(evidence,before),hi=frontier(evidence,after);
        if(lo>hi || hi>evidence.trace().size()) throw new AssertionEvidenceException("invalid traffic window");
        var target=new PartitionReference(new TopicReference.Resolved(partition.topic()),partition.partition());
        var requests=new HashMap<RequestId,ScenarioEvent.RequestObserved>();
        for(var event:evidence.trace()) if(event instanceof ScenarioEvent.RequestObserved r && r.api().equals(api) && r.sequence()>lo && r.sequence()<=hi) {
            if(r.partitionsTruncated() || r.partitions().stream().anyMatch(p->p.topic() instanceof TopicReference.Unresolved)) throw new AssertionEvidenceException("incomplete partition attribution");
            if(!r.partitions().contains(target)) continue;
            if(broker.isPresent() && r.broker()!=broker.getAsInt()) {
                if(selectBroker) continue;
                return fail("wrong broker "+r.broker());
            }
            if(allAcks && r.produceAcks().orElseThrow(()->new AssertionEvidenceException("missing acks"))!=-1) return fail("acks changed");
            if(requests.put(r.requestId(),r)!=null) throw new AssertionEvidenceException("duplicate request identity");
        }
        if(requests.size()<minimum || requests.size()>maximum) return fail("request count "+requests.size());
        var codes=new HashSet<Integer>(); var answered=new HashSet<RequestId>();
        if(!requiredCodes.isEmpty()) for(var event:evidence.trace()) if(event instanceof ScenarioEvent.ResponseWritten r && requests.containsKey(r.requestId()) && r.sequence()<=hi) {
            var req=requests.get(r.requestId());
            if(req.responseAttributionUnknown() || r.sequence()<=req.sequence() || !answered.add(r.requestId())) throw new AssertionEvidenceException("ambiguous response attribution");
            var errors=r.errors().orElseThrow(()->new AssertionEvidenceException("missing response codes"));
            var entities=errors.completeEntities().orElseThrow(()->new AssertionEvidenceException("truncated response codes"));
            var selected=entities.stream().filter(x->x.group().isEmpty() && x.entity().equals(new ResponseErrors.Entity.Partition(target))).toList();
            // A fetch-session response can omit a partition. It proves no code for that partition.
            if(selected.size()>1) throw new AssertionEvidenceException("duplicate partition response");
            if(selected.size()==1 && errors.topLevel().map(x->x.value()==0).orElse(true)) codes.add((int)selected.get(0).error().value());
        }
        return codes.containsAll(requiredCodes)?AssertionResult.pass(name()):fail("observed partition codes "+codes+", expected "+requiredCodes);
    }
    private long frontier(Evidence e,String name) {
        var snapshot=e.witness(name);
        if(!(snapshot.query() instanceof StateQuery.PartitionOffsets q) || !q.partitions().contains(partition)) throw new AssertionEvidenceException("wrong partition witness");
        return snapshot.frontier().orElseThrow(()->new AssertionEvidenceException("missing frontier"));
    }
    private AssertionResult fail(String why) {return AssertionResult.fail(name(),why);}
}
