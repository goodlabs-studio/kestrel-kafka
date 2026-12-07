// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package studio.goodlabs.kafka.kestrel.domain.assertion;

import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.capability.*;
import studio.goodlabs.kafka.kestrel.domain.event.*;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee;

/** A native classic transaction follows a witnessed transaction-coordinator move. */
public record TransactionCoordinatorRecoveryOracle(String transactionalId, String before, String moved, String after, RuleId rule) implements EvidenceAssertion {
    public TransactionCoordinatorRecoveryOracle {
        Objects.requireNonNull(rule);
        if(transactionalId.isBlank() || before.isBlank() || moved.isBlank() || after.isBlank() || Set.of(before,moved,after).size()!=3) throw new IllegalArgumentException("invalid transaction recovery window");
    }
    @Override public String name(){return "transaction coordinator recovery "+transactionalId;}
    @Override public List<WitnessRequirement> witnesses(){return List.of(new WitnessRequirement(before,"topology",ConsistencyGuarantee.AT_LEAST_FRONTIER),new WitnessRequirement(moved,"topology",ConsistencyGuarantee.AT_LEAST_FRONTIER),new WitnessRequirement(after,"topology",ConsistencyGuarantee.AT_LEAST_FRONTIER));}
    @Override public Set<CapabilityRequirement> requires(){
        var required=new LinkedHashSet<>(EvidenceAssertion.super.requires());
        required.add(new CapabilityRequirement(new CapabilityId("state.field.topology.transaction-coordinator")));
        for(var c:List.of(ObservationCapabilities.REQUEST_OBSERVED,ObservationCapabilities.PRODUCER_IDENTITY,ObservationCapabilities.RESPONSE_WRITTEN,ObservationCapabilities.RESPONSE_ERRORS,ObservationCapabilities.FAULT_APPLIED,ObservationCapabilities.END_TXN_COMMIT))required.add(new CapabilityRequirement(c));
        return Set.copyOf(required);
    }
    @Override public AssertionResult evaluate(Evidence e){
        int old=CoordinatorRouteOracle.transactionCoordinator(e,before,transactionalId), successor=CoordinatorRouteOracle.transactionCoordinator(e,after,transactionalId);
        long lo=GroupTrafficOracle.frontier(e,before),mid=GroupTrafficOracle.frontier(e,moved),hi=GroupTrafficOracle.frontier(e,after);
        if(lo>=mid || mid>hi || hi>e.trace().size())throw new AssertionEvidenceException("invalid coordinator recovery frontiers");
        if(old==successor || CoordinatorRouteOracle.transactionCoordinator(e,moved,transactionalId)!=successor)return fail("transaction coordinator never moved");
        Map<RequestId,ScenarioEvent.RequestObserved> requests=new HashMap<>();
        Map<RequestId,ScenarioEvent.ResponseWritten> answers=new HashMap<>();
        ScenarioEvent.FaultApplied trigger=null;
        for(var ev:e.trace()){
            if(ev instanceof ScenarioEvent.RequestObserved r && r.sequence()>lo && r.sequence()<=hi && (r.api().value()==24 || r.api().value()==26)){
                var id=r.producer().flatMap(ProducerIdentity::transactionalId).orElseThrow(()->new AssertionEvidenceException("unreported transaction identity"));
                if(!id.equals(transactionalId))continue;
                if(r.api().value()==24 && r.version()>3)return fail("non-client AddPartitionsToTxn version");
                if(r.responseAttributionUnknown() || requests.put(r.requestId(),r)!=null)throw new AssertionEvidenceException("ambiguous transaction request");
            }
            if(ev instanceof ScenarioEvent.FaultApplied a && a.ruleId().equals(rule)){
                if(trigger!=null)return fail("duplicate coordinator mutation");
                trigger=a;
            }
            if(ev instanceof ScenarioEvent.ResponseWritten a && requests.containsKey(a.requestId())){
                if(a.sequence()<=requests.get(a.requestId()).sequence() || answers.put(a.requestId(),a)!=null)throw new AssertionEvidenceException("ambiguous transaction response");
            }
        }
        if(trigger==null)return fail("missing coordinator mutation");
        var request=requests.get(trigger.requestId());
        if(request==null || request.api().value()!=24 || request.broker()!=old || trigger.sequence()<=request.sequence() || trigger.sequence()>mid || trigger.phase()!=studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase.BEFORE_APPLY || !trigger.actionKind().equals("apply-mutation"))return fail("mutation was not triggered by the old coordinator's own AddPartitionsToTxn");
        long refused=0, enrolled=0, committed=0;
        for(var a:answers.values().stream().sorted(Comparator.comparingLong(ScenarioEvent.ResponseWritten::sequence)).toList()){
            var r=requests.get(a.requestId());
            if(a.sequence()<=trigger.sequence())continue;
            if(r.api().value()==24){
                int code=partitionCode(r,a);
                if(r.broker()==old && code==16)refused=a.sequence();
                if(r.broker()==successor && code==0 && refused!=0 && r.sequence()>refused)enrolled=a.sequence();
            } else if(r.broker()==successor && enrolled!=0 && r.sequence()>enrolled && r.details().endTxnCommit().orElseThrow(()->new AssertionEvidenceException("missing EndTxn intent"))){
                var errors=a.errors().orElseThrow(()->new AssertionEvidenceException("missing EndTxn errors"));
                if(errors.completeEntities().orElseThrow(()->new AssertionEvidenceException("truncated EndTxn errors")).isEmpty() && errors.topLevel().orElseThrow(()->new AssertionEvidenceException("missing EndTxn top-level error")).value()==0)committed=a.sequence();
            }
        }
        return committed!=0?AssertionResult.pass(name()):fail("missing ordered old NOT_COORDINATOR, successor enrollment and successor commit responses");
    }
    private static int partitionCode(ScenarioEvent.RequestObserved request,ScenarioEvent.ResponseWritten response){
        if(request.partitionsTruncated() || request.partitions().isEmpty() || request.partitions().stream().anyMatch(p->p.topic() instanceof TopicReference.Unresolved))throw new AssertionEvidenceException("incomplete AddPartitionsToTxn request partitions");
        var remaining=new HashSet<>(request.partitions());
        if(remaining.size()!=request.partitions().size())throw new AssertionEvidenceException("duplicate enrollment partitions");
        var errors=response.errors().orElseThrow(()->new AssertionEvidenceException("missing enrollment response errors"));
        if(errors.topLevel().isPresent() && errors.topLevel().get().value()!=0)throw new AssertionEvidenceException("unexpected classic enrollment top-level error");
        Integer code=null; boolean mixed=false;
        for(var entity:errors.completeEntities().orElseThrow(()->new AssertionEvidenceException("truncated enrollment errors"))){
            if(!(entity.entity() instanceof ResponseErrors.Entity.Partition p) || entity.group().isPresent() || !remaining.remove(p.partition()))throw new AssertionEvidenceException("contradictory enrollment response partitions");
            int next=entity.error().value();
            if(code!=null && code!=next) mixed=true;
            code=next;
        }
        if(!remaining.isEmpty() || code==null)throw new AssertionEvidenceException("incomplete enrollment response");
        return mixed?-1:code;
    }
    private AssertionResult fail(String text){return AssertionResult.fail(name(),text);}
}
