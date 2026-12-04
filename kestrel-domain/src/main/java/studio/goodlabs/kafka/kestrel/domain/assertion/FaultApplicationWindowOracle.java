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
import studio.goodlabs.kafka.kestrel.domain.state.StateAnswer;

/** Exact applications of a named rule to requests observed in (after, through].
 * Evaluate on the complete trace, including applications recorded after the closing frontier.
 * This is request attribution, not a claim that a client read a response. */
public record FaultApplicationWindowOracle(RuleId rule,KafkaApiKey api,int exactly,String afterWitness,String throughWitness) implements EvidenceAssertion {
    public FaultApplicationWindowOracle {
        Objects.requireNonNull(rule); Objects.requireNonNull(api); Objects.requireNonNull(afterWitness); Objects.requireNonNull(throughWitness);
        if(exactly<0 || afterWitness.isBlank() || throughWitness.isBlank() || afterWitness.equals(throughWitness)) throw new IllegalArgumentException("invalid fault application window");
    }
    @Override public String name(){return "fault-applications:"+rule.value()+":"+api.value()+":"+afterWitness+":"+throughWitness+"="+exactly;}
    @Override public List<WitnessRequirement> witnesses(){return List.of(new WitnessRequirement(afterWitness,"partition-offsets",ConsistencyGuarantee.AT_LEAST_FRONTIER),new WitnessRequirement(throughWitness,"partition-offsets",ConsistencyGuarantee.AT_LEAST_FRONTIER));}
    @Override public Set<CapabilityRequirement> requires(){
        var r=new HashSet<>(EvidenceAssertion.super.requires());
        r.add(new CapabilityRequirement(ObservationCapabilities.REQUEST_OBSERVED));
        r.add(new CapabilityRequirement(ObservationCapabilities.FAULT_APPLIED));
        return Set.copyOf(r);
    }
    @Override public AssertionResult evaluate(Evidence evidence){
        var startWitness=evidence.witness(afterWitness);
        var endWitness=evidence.witness(throughWitness);
        if(!(startWitness.answer() instanceof StateAnswer.Present) || !(endWitness.answer() instanceof StateAnswer.Present))throw new AssertionEvidenceException("unavailable fault window witness");
        long start=startWitness.frontier().orElseThrow(()->new AssertionEvidenceException("missing fault window start"));
        long end=endWitness.frontier().orElseThrow(()->new AssertionEvidenceException("missing fault window end"));
        if(start<0 || end<start || end>evidence.trace().size())throw new AssertionEvidenceException("invalid fault window frontiers");
        Map<RequestId,ScenarioEvent.RequestObserved> requests=new HashMap<>();
        for(var event:evidence.trace())if(event instanceof ScenarioEvent.RequestObserved r && requests.putIfAbsent(r.requestId(),r)!=null)throw new AssertionEvidenceException("duplicate request identity");
        Set<RequestId> applied=new HashSet<>(); long count=0;
        for(var event:evidence.trace())if(event instanceof ScenarioEvent.FaultApplied f && f.ruleId().equals(rule)){
            var r=requests.get(f.requestId());
            if(r==null || !r.api().equals(api) || r.sequence()>=f.sequence() || !applied.add(f.requestId()))throw new AssertionEvidenceException("missing, wrong API, unordered or duplicate fault attribution for "+rule.value());
            if(r.sequence()>start && r.sequence()<=end)count++;
        }
        return count==exactly?AssertionResult.pass(name()):AssertionResult.fail(name(),"observed "+count+" applications, expected "+exactly);
    }
}
