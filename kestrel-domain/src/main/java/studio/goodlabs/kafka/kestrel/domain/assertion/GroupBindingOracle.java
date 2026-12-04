// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import studio.goodlabs.kafka.kestrel.domain.kafka.CoordinatorKind;

import java.util.List;
import studio.goodlabs.kafka.kestrel.domain.kafka.CoordinatorKind;
import studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee;

/** The adapter must use the actual successful entry; group traffic/membership assertions independently prove its effects. */
public record GroupBindingOracle(String actor,int ordinal,String lookupActor,int lookupOrdinal,String group,int broker,String before,String after) implements EvidenceAssertion {
    public GroupBindingOracle {if(actor.isBlank() || lookupActor.isBlank() || actor.equals(lookupActor) || ordinal<1 || ordinal>256 || lookupOrdinal<1 || lookupOrdinal>=ordinal || group.isBlank() || broker<0 || before.isBlank() || after.isBlank() || before.equals(after))throw new IllegalArgumentException("invalid group binding assertion");}
    @Override public String name(){return "bound group "+group+" on broker "+broker;}
    @Override public boolean requiresWorkload(){return true;}
    @Override public List<WitnessRequirement> witnesses(){return List.of(before,after).stream().map(n->new WitnessRequirement(n,"topology",ConsistencyGuarantee.AT_LEAST_FRONTIER)).toList();}
    @Override public AssertionResult evaluate(Evidence e){
        var report=e.workload(CoordinatorDiscoveryReport.class);var bound=report.groupBinding(actor,ordinal);var lookup=report.lookup(lookupActor,lookupOrdinal);var key=lookup.key(group);
        if(!bound.lookupActor().equals(lookupActor) || bound.lookupOrdinal()!=lookupOrdinal || !bound.group().equals(group) || bound.node()!=broker || lookup.kind()!=CoordinatorKind.GROUP || key.error()!=0 || key.node()!=broker || !key.endpoint().equals(bound.endpoint()))return AssertionResult.fail(name(),"binding does not use the successful entry");
        if(CoordinatorLookupOracle.coordinator(e,before,CoordinatorKind.GROUP,group)!=broker || CoordinatorLookupOracle.coordinator(e,after,CoordinatorKind.GROUP,group)!=broker || GroupTrafficOracle.frontier(e,before)>GroupTrafficOracle.frontier(e,after))return AssertionResult.fail(name(),"independent group placement differs");
        return AssertionResult.pass(name());
    }
}
