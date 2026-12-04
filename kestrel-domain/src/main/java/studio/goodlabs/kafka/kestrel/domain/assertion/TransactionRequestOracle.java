// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.capability.*;
import studio.goodlabs.kafka.kestrel.domain.event.*;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;
import studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee;

/** Count requests for a transaction identity and optionally prove every named fault hit that selection. */
public record TransactionRequestOracle(KafkaApiKey api, String transactionalId, Optional<Boolean> commit,
        String beforeWitness, int minimum, int maximum, Optional<RuleId> rule, int faultCount, String afterWitness, OptionalInt faultError) implements EvidenceAssertion {
    public TransactionRequestOracle {
        Objects.requireNonNull(faultError); Objects.requireNonNull(api); Objects.requireNonNull(commit); Objects.requireNonNull(rule); Objects.requireNonNull(beforeWitness); Objects.requireNonNull(afterWitness);
        if(transactionalId.isBlank() || minimum<0 || maximum<minimum || faultCount<0 || faultCount>maximum
                || faultError.isPresent() && (rule.isEmpty() || faultError.getAsInt()<=0 || faultError.getAsInt()>Short.MAX_VALUE || (api.value()!=0 && api.value()!=26))
                || rule.isPresent()!=(faultCount>0) || (commit.isPresent() && api.value()!=26))
            throw new IllegalArgumentException("invalid transactional request assertion");
    }
    public TransactionRequestOracle(KafkaApiKey api,String transactionalId,Optional<Boolean> commit,String beforeWitness,int minimum,int maximum,Optional<RuleId> rule,int faultCount) { this(api,transactionalId,commit,beforeWitness,minimum,maximum,rule,faultCount,"",OptionalInt.empty()); }
    public TransactionRequestOracle(KafkaApiKey api,String transactionalId,Optional<Boolean> commit,String beforeWitness,int minimum,int maximum,Optional<RuleId> rule,int faultCount,String afterWitness) { this(api,transactionalId,commit,beforeWitness,minimum,maximum,rule,faultCount,afterWitness,OptionalInt.empty()); }
    @Override public String name() { return "transaction " + transactionalId + " API " + api.value() + " commit=" + commit + " count ["+minimum+","+maximum+"]"; }
    @Override public List<WitnessRequirement> witnesses() {
        var requirements=new ArrayList<WitnessRequirement>();
        if(!beforeWitness.isEmpty()) requirements.add(new WitnessRequirement(beforeWitness,"partition-offsets",ConsistencyGuarantee.AT_LEAST_FRONTIER));
        if(!afterWitness.isEmpty()) requirements.add(new WitnessRequirement(afterWitness,"partition-offsets",ConsistencyGuarantee.AT_LEAST_FRONTIER));
        return List.copyOf(requirements);
    }
    @Override public Set<CapabilityRequirement> requires() {
        var required=new LinkedHashSet<>(EvidenceAssertion.super.requires());
        required.add(new CapabilityRequirement(ObservationCapabilities.REQUEST_OBSERVED));
        required.add(new CapabilityRequirement(ObservationCapabilities.PRODUCER_IDENTITY));
        if(commit.isPresent()) required.add(new CapabilityRequirement(ObservationCapabilities.END_TXN_COMMIT));
        if(rule.isPresent()) required.add(new CapabilityRequirement(ObservationCapabilities.FAULT_APPLIED));
        if(faultError.isPresent()) {
            required.add(new CapabilityRequirement(ObservationCapabilities.RESPONSE_WRITTEN));
            required.add(new CapabilityRequirement(ObservationCapabilities.RESPONSE_ERRORS));
        }
        return Set.copyOf(required);
    }
    @Override public AssertionResult evaluate(Evidence evidence) {
        long lo=beforeWitness.isEmpty()?0:evidence.witness(beforeWitness).frontier().orElseThrow(()->new AssertionEvidenceException("missing transaction window frontier"));
        long hi=afterWitness.isEmpty()?evidence.trace().size():evidence.witness(afterWitness).frontier().orElseThrow(()->new AssertionEvidenceException("missing end frontier"));
        if(lo<0 || lo>hi || hi>evidence.trace().size()) throw new AssertionEvidenceException("invalid transaction window");
        Map<RequestId,ScenarioEvent.RequestObserved> selected=new HashMap<>();
        for(var event:evidence.trace()) if(event instanceof ScenarioEvent.RequestObserved r && r.sequence()>lo && r.sequence()<=hi && r.api().equals(api)) {
            var identity=r.producer().flatMap(ProducerIdentity::transactionalId).orElseThrow(()->new AssertionEvidenceException("transaction identity not reported for API " + api.value()));
            if(!transactionalId.equals(identity)) continue;
            if(commit.isPresent() && !commit.get().equals(r.details().endTxnCommit().orElseThrow(()->new AssertionEvidenceException("EndTxn intent not reported")))) continue;
            if(selected.put(r.requestId(),r)!=null) throw new AssertionEvidenceException("duplicate request identity");
        }
        Map<RequestId,ScenarioEvent.FaultApplied> applied=new HashMap<>();
        for(var event:evidence.trace()) if(event instanceof ScenarioEvent.FaultApplied f && rule.filter(f.ruleId()::equals).isPresent()) {
            if(!selected.containsKey(f.requestId()) || f.sequence()<=selected.get(f.requestId()).sequence() || applied.put(f.requestId(),f)!=null) return AssertionResult.fail(name(),"fault acted on wrong or duplicate request");
        }
        if(faultError.isPresent()) {
            Set<RequestId> answered=new HashSet<>();
            for(var event:evidence.trace()) if(event instanceof ScenarioEvent.ResponseWritten r && applied.containsKey(r.requestId())) {
                var req=selected.get(r.requestId()); var fault=applied.get(r.requestId());
                if(req.responseAttributionUnknown() || r.sequence()<=fault.sequence() || !answered.add(r.requestId())) throw new AssertionEvidenceException("ambiguous fault response attribution");
                var errors=r.errors().orElseThrow(()->new AssertionEvidenceException("missing fault response errors"));
                var entities=errors.completeEntities().orElseThrow(()->new AssertionEvidenceException("truncated fault response errors"));
                int code=faultError.getAsInt();
                boolean matches;
                if(api.value()==26) matches=errors.topLevel().map(x->x.value()==code).orElse(false) && entities.isEmpty();
                else {
                    if(req.partitionsTruncated() || req.partitions().stream().anyMatch(p->p.topic() instanceof TopicReference.Unresolved)) throw new AssertionEvidenceException("incomplete fault request partitions");
                    Set<PartitionReference> remaining=new HashSet<>(req.partitions());
                    matches=!remaining.isEmpty() && errors.topLevel().map(x->x.value()==0).orElse(true);
                    for(var entity:entities) if(!(entity.entity() instanceof ResponseErrors.Entity.Partition p) || !remaining.remove(p.partition()) || entity.group().isPresent() || entity.error().value()!=code) matches=false;
                    matches &= remaining.isEmpty();
                }
                if(!matches) return AssertionResult.fail(name(),"fault response did not carry expected error "+code);
            }
            if(!answered.equals(applied.keySet())) return AssertionResult.fail(name(),"missing fault response");
        }
        return selected.size()>=minimum && selected.size()<=maximum && applied.size()==faultCount
                ? AssertionResult.pass(name()):AssertionResult.fail(name(),"observed "+selected.size()+" requests, "+applied.size()+" attributed fault applications");
    }
}
