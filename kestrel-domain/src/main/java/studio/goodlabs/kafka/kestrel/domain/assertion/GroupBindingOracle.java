// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import studio.goodlabs.kafka.kestrel.domain.kafka.CoordinatorKind;

import java.util.List;
import studio.goodlabs.kafka.kestrel.domain.kafka.CoordinatorKind;
import studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee;

/** The adapter must use the actual successful entry; group traffic/membership assertions independently prove its effects. */
public record GroupBindingOracle(String actor,ActionRef action,String lookupActor,ActionRef lookup,String group,int broker,String before,String after) implements EvidenceAssertion, ActionReferences {
    @Override public List<ActionRef> references(){return List.of(action,lookup);}
    @Override public List<ActionRef> inPlanOrder(){return List.of(lookup,action);}
    public GroupBindingOracle {if(actor.isBlank() || lookupActor.isBlank() || actor.equals(lookupActor) || group.isBlank() || broker<0 || before.isBlank() || after.isBlank() || before.equals(after))throw new IllegalArgumentException("invalid group binding assertion");}
    @Override public String name(){return "bound group "+group+" on broker "+broker;}
    @Override public boolean requiresWorkload(){return true;}
    @Override public List<WitnessRequirement> witnesses(){return List.of(before,after).stream().map(n->new WitnessRequirement(n,"topology",ConsistencyGuarantee.AT_LEAST_FRONTIER)).toList();}
    @Override public AssertionResult evaluate(Evidence e){
        var report=e.workload(CoordinatorDiscoveryReport.class);var bound=report.groupBinding(actor,action);var found=report.lookup(lookupActor,lookup);var key=found.key(group);
        if(!bound.lookupActor().equals(lookupActor) || !bound.lookup().equals(lookup.id()) || !bound.group().equals(group) || bound.node()!=broker || found.kind()!=CoordinatorKind.GROUP || key.error()!=0 || key.node()!=broker || !key.endpoint().equals(bound.endpoint()))return AssertionResult.fail(name(),"binding does not use the successful entry");
        if(CoordinatorLookupOracle.coordinator(e,before,CoordinatorKind.GROUP,group)!=broker || CoordinatorLookupOracle.coordinator(e,after,CoordinatorKind.GROUP,group)!=broker || GroupTrafficOracle.frontier(e,before)>GroupTrafficOracle.frontier(e,after))return AssertionResult.fail(name(),"independent group placement differs");
        return AssertionResult.pass(name());
    }
}
