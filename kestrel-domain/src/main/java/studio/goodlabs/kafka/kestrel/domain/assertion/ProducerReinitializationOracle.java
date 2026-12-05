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
import studio.goodlabs.kafka.kestrel.domain.state.*;

/** An idempotent producer must either retain its batch identity, bump its epoch at sequence zero, or initialize a new identity
 * after a before-apply UNKNOWN_PRODUCER_ID. A successful retry must actually be observed. */
public record ProducerReinitializationOracle(TopicPartition partition, RuleId rule, String before, String after, int maxAttempts,boolean cold) implements EvidenceAssertion {
    public ProducerReinitializationOracle(TopicPartition partition,RuleId rule,String before,String after,int maxAttempts){this(partition,rule,before,after,maxAttempts,false);}
    public ProducerReinitializationOracle { Objects.requireNonNull(partition); Objects.requireNonNull(rule); if(before.isBlank() || after.isBlank() || before.equals(after) || maxAttempts<2) throw new IllegalArgumentException("invalid identity recovery window"); }
    @Override public String name() {return "producer identity recovery "+partition+(cold?" (cold)":"");}
    @Override public List<WitnessRequirement> witnesses() {return List.of(before,after).stream().map(n->new WitnessRequirement(n,"partition-offsets",ConsistencyGuarantee.AT_LEAST_FRONTIER)).toList();}
    @Override public Set<CapabilityRequirement> requires() {
        var r=new LinkedHashSet<>(EvidenceAssertion.super.requires());
        for(var c:List.of(ObservationCapabilities.REQUEST_OBSERVED,ObservationCapabilities.PRODUCER_IDENTITY,ObservationCapabilities.FAULT_APPLIED,ObservationCapabilities.RESPONSE_WRITTEN,ObservationCapabilities.RESPONSE_ERRORS)) r.add(new CapabilityRequirement(c));
        return Set.copyOf(r);
    }
    @Override public AssertionResult evaluate(Evidence evidence) {
        long lo=frontier(evidence,before),hi=frontier(evidence,after);
        if(lo>hi || hi>evidence.trace().size()) throw new AssertionEvidenceException("invalid identity window");
        var target=new PartitionReference(new TopicReference.Resolved(partition.topic()),partition.partition());
        var selected=new ArrayList<ScenarioEvent.RequestObserved>(); ScenarioEvent.RequestObserved warm=null;
        var faults=new ArrayList<ScenarioEvent.FaultApplied>(); var inits=new ArrayList<ScenarioEvent.RequestObserved>();
        for(var event:evidence.trace()) {
            if(event.sequence()>hi) continue;
            if(event instanceof ScenarioEvent.FaultApplied f && f.ruleId().equals(rule)) faults.add(f);
            if(!(event instanceof ScenarioEvent.RequestObserved r)) continue;
            if(r.api().value()==22 && r.sequence()>lo) inits.add(r);
            if(r.api().value()!=0) continue;
            if(r.partitionsTruncated() || r.partitions().stream().anyMatch(p->p.topic() instanceof TopicReference.Unresolved)) throw new AssertionEvidenceException("incomplete Produce attribution");
            if(!r.partitions().contains(target)) continue;
            if(r.sequence()<=lo) warm=r; else selected.add(r);
        }
        if((cold?warm!=null:warm==null) || faults.size()!=1 || selected.size()<2 || selected.size()>maxAttempts) return fail("missing warm producer, fault or bounded retry");
        var fault=faults.get(0); var first=selected.get(0); var last=selected.get(selected.size()-1);
        if(!fault.requestId().equals(first.requestId()) || fault.phase()!=RequestPhase.BEFORE_APPLY || !fault.actionKind().equals("return-error") || fault.sequence()<=first.sequence() || fault.sequence()>=last.sequence()) return fail("wrong fault attribution");
        var initial=identity(first,target);var old=cold?initial:identity(warm,target); var recovered=identity(last,target);if(cold && !initial.baseSequencesOf(target).equals(List.of(0)))return fail("first Produce did not start at sequence zero");
        if(cold){
            boolean initialized=false;
            for(var init:inits){
                if(init.sequence()>=first.sequence())continue;
                var responses=evidence.trace().stream().filter(ScenarioEvent.ResponseWritten.class::isInstance).map(ScenarioEvent.ResponseWritten.class::cast).filter(r->r.requestId().equals(init.requestId()) && r.sequence()<first.sequence()).toList();
                if(responses.isEmpty())continue;
                if(responses.size()!=1 || init.responseAttributionUnknown() || responses.get(0).sequence()<=init.sequence())throw new AssertionEvidenceException("ambiguous initial producer response");
                var errors=responses.get(0).errors().orElseThrow(()->new AssertionEvidenceException("missing InitProducerID response code"));
                if(errors.completeEntities().isEmpty())throw new AssertionEvidenceException("incomplete initialization response");
                if(errors.topLevel().orElseThrow(()->new AssertionEvidenceException("missing initialization verdict")).value()==0)initialized=true;
            }
            if(!initialized)return fail("no successful initial producer response before first Produce");
        }
        if(old.producerId()!=initial.producerId() || old.producerEpoch()!=initial.producerEpoch()) return fail("faulted operation did not use warm identity");
        boolean reinit=inits.stream().anyMatch(r->r.sequence()>fault.sequence() && r.sequence()<last.sequence());
        if(reinit) {
            if(recovered.producerId()==old.producerId() && recovered.producerEpoch()==old.producerEpoch() || recovered.baseSequencesOf(target).get(0)!=0) return fail("reinitialization did not reset identity and sequence");
        } else if(!initial.equals(recovered)) {
            // KIP-360: a client may keep the producer id, bump the epoch itself and restart at sequence zero; no InitProducerID is sent.
            boolean bumped=recovered.producerId()==old.producerId() && recovered.producerEpoch()>old.producerEpoch() && recovered.baseSequencesOf(target).equals(List.of(0));
            if(!bumped) return fail("retry changed batch identity without reinitialization or an epoch bump");
        }
        var expected=Map.of(first.requestId(),59,last.requestId(),0); var seen=new HashSet<RequestId>();
        for(var event:evidence.trace()) if(event instanceof ScenarioEvent.ResponseWritten r && expected.containsKey(r.requestId()) && r.sequence()<=hi) {
            var err=r.errors().orElseThrow(()->new AssertionEvidenceException("missing Produce response"));
            if(err.entitiesTruncated() || !seen.add(r.requestId()) || r.sequence()<=(r.requestId().equals(first.requestId())?fault.sequence():last.sequence())) throw new AssertionEvidenceException("ambiguous Produce response");
            if(err.errorFor(target).map(x->(int)x.value()).orElse(-1) .intValue()!=expected.get(r.requestId()).intValue() || !err.topLevel().map(x->x.value()==0).orElse(true)) return fail("unexpected recovery response");
        }
        return seen.equals(expected.keySet())?AssertionResult.pass(name()):fail("missing fault or successful response");
    }
    private ProducerIdentity identity(ScenarioEvent.RequestObserved r,PartitionReference target) {
        var id=r.producer().orElseThrow(()->new AssertionEvidenceException("missing producer identity"));
        if(r.responseAttributionUnknown() || !id.declared() || id.producerEpoch()<0 || id.transactionalId().isPresent() || id.completeBatches().isEmpty() || id.batches().size()!=1 || !id.batches().get(0).partition().equals(target)) throw new AssertionEvidenceException("incomplete idempotent batch identity");
        return id;
    }
    private long frontier(Evidence e,String name) {var w=e.witness(name); if(!(w.query() instanceof StateQuery.PartitionOffsets q) || !q.partitions().contains(partition)) throw new AssertionEvidenceException("wrong partition witness"); return w.frontier().orElseThrow(()->new AssertionEvidenceException("missing frontier"));}
    private AssertionResult fail(String why) {return AssertionResult.fail(name(),why);}
}
