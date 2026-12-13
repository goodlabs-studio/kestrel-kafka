// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import static studio.goodlabs.kafka.kestrel.domain.assertion.WitnessReading.*;

import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import studio.goodlabs.kafka.kestrel.domain.kafka.CoordinatorKind;
import studio.goodlabs.kafka.kestrel.domain.kafka.CoordinatorKey;

import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.capability.*;
import studio.goodlabs.kafka.kestrel.domain.event.*;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.state.*;

/** Compare a client lookup with independently witnessed placement and its actual backend responses. */
public record CoordinatorLookupOracle(String actor,ActionRef action,String before,String after,CoordinatorKind kind,int version,List<CoordinatorKey> expected,Optional<RuleId> fault) implements EvidenceAssertion, ActionReferences {
    @Override public List<ActionRef> references(){return List.of(action);}
    public CoordinatorLookupOracle {
        Objects.requireNonNull(fault);Objects.requireNonNull(kind);expected=List.copyOf(expected);
        if(expected.isEmpty() || version!=3 && version!=4 || version==3 && expected.size()!=1 || expected.size()>64 || expected.stream().map(CoordinatorKey::key).distinct().count()!=expected.size())throw new IllegalArgumentException("invalid coordinator lookup");
        if(actor.isBlank() || before.isBlank() || after.isBlank() || before.equals(after))throw new IllegalArgumentException("invalid lookup evidence window");
    }
    @Override public String name(){return "coordinator lookup "+actor+"/"+action;}
    @Override public boolean requiresWorkload(){return true;}
    @Override public List<WitnessRequirement> witnesses(){return List.of(before,after).stream().map(n->new WitnessRequirement(n,"topology",ConsistencyGuarantee.AT_LEAST_FRONTIER)).toList();}
    @Override public Set<CapabilityRequirement> requires(){var r=new LinkedHashSet<>(EvidenceAssertion.super.requires());for(var c:List.of(ObservationCapabilities.REQUEST_OBSERVED,ObservationCapabilities.COORDINATOR_KEYS,ObservationCapabilities.RESPONSE_WRITTEN,ObservationCapabilities.RESPONSE_ERRORS))r.add(new CapabilityRequirement(c));if(fault.isPresent())r.add(new CapabilityRequirement(ObservationCapabilities.FAULT_APPLIED));if(kind==CoordinatorKind.TRANSACTION)r.add(new CapabilityRequirement(new CapabilityId("state.field.topology.transaction-coordinator")));return Set.copyOf(r);}
    @Override public AssertionResult evaluate(Evidence e){
        var claim=e.workload(CoordinatorDiscoveryReport.class).lookup(actor,action);
        if(claim.kind()!=kind || claim.version()!=version || !claim.keys().stream().map(k->new CoordinatorKey(k.key(),k.error())).toList().equals(expected))return fail("client lookup differs from declared expectation");
        var keys=claim.keys().stream().map(CoordinatorDiscoveryReport.Key::key).toList();
        for(var key:claim.keys()){
            int a=coordinator(e,before,claim.kind(),key.key()),b=coordinator(e,after,claim.kind(),key.key());
            if(a!=b || key.error()==0 && key.node()!=a)return fail("client coordinator differs from stable independent placement");
        }
        var requests=requests(e,before,after,10);
        if(requests.size()!=claim.attempts())return fail("lookup attempts differ from backend request count");
        var ids=new HashSet<RequestId>();
        for(int i=0;i<requests.size();i++){
            var r=requests.get(i);
            var detail=r.details().coordinatorKeys().orElseThrow(()->new AssertionEvidenceException("missing coordinator keys"));
            if(!ids.add(r.requestId()) || r.version()!=claim.version() || detail.keyType().orElse(-1)!=(claim.kind()==CoordinatorKind.GROUP?0:1) || !detail.completeKeys().orElseThrow(()->new AssertionEvidenceException("truncated coordinator keys")).equals(keys))return fail("backend lookup keys, version or namespace differs");
            var answer=answer(e,r);
            if(claim.version()==3){int expected=i+1==requests.size()?claim.keys().get(0).error():claim.precedingErrors().get(i);if(top(answer)!=expected)return fail("scalar lookup response differs");}
            else {
                var errors=answer.errors().orElseThrow(()->new AssertionEvidenceException("missing batched response"));
                var actual=errors.completeEntities().orElseThrow(()->new AssertionEvidenceException("truncated batched response"));
                if(errors.topLevel().isPresent() || actual.size()!=keys.size())return fail("batched response shape differs");
                for(int j=0;j<keys.size();j++){var x=actual.get(j);if(!x.entity().equals(new ResponseErrors.Entity.CoordinatorKey(keys.get(j))) || x.group().isPresent() || x.error().value()!=claim.keys().get(j).error())return fail("batched response key/order/code differs");}
            }
            if(fault.isPresent() && i+1==requests.size()){
                var applied=e.trace().stream().filter(x->x instanceof ScenarioEvent.FaultApplied f && f.ruleId().equals(fault.orElseThrow())).map(ScenarioEvent.FaultApplied.class::cast).toList();
                if(applied.size()!=1 || !applied.get(0).requestId().equals(r.requestId()) || applied.get(0).sequence()<=r.sequence() || applied.get(0).sequence()>=answer.sequence())return fail("fault did not apply to this lookup before its response");
            }
        }
        return AssertionResult.pass(name());
    }
    private AssertionResult fail(String reason){return AssertionResult.fail(name(),reason);}
}
