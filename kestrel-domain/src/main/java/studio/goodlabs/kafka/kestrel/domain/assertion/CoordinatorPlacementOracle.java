// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import studio.goodlabs.kafka.kestrel.domain.kafka.CoordinatorKind;

import java.util.List;
import studio.goodlabs.kafka.kestrel.domain.kafka.CoordinatorKind;
import studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee;

/** A named group must be independently placed on the declared broker at both frontiers. */
public record CoordinatorPlacementOracle(String group,int broker,String before,String after) implements EvidenceAssertion {
    public CoordinatorPlacementOracle {if(group.isBlank() || broker<0 || before.isBlank() || after.isBlank() || before.equals(after))throw new IllegalArgumentException("invalid group placement assertion");}
    @Override public String name(){return "group placement "+group+" on "+broker;}
    @Override public List<WitnessRequirement> witnesses(){return List.of(before,after).stream().map(n->new WitnessRequirement(n,"topology",ConsistencyGuarantee.AT_LEAST_FRONTIER)).toList();}
    @Override public AssertionResult evaluate(Evidence e){
        if(GroupTrafficOracle.frontier(e,before)>GroupTrafficOracle.frontier(e,after))throw new AssertionEvidenceException("reversed group placement window");
        return CoordinatorLookupOracle.coordinator(e,before,CoordinatorKind.GROUP,group)==broker && CoordinatorLookupOracle.coordinator(e,after,CoordinatorKind.GROUP,group)==broker?AssertionResult.pass(name()):AssertionResult.fail(name(),"group placement differs");
    }
}
