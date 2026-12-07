// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import java.util.List;
import java.util.Set;
import studio.goodlabs.kafka.kestrel.domain.kafka.CoordinatorKind;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee;

/** Require an independently witnessed transaction coordinator at both frontiers. */
public record TransactionPlacementOracle(String transactionalId,int broker,String before,String after) implements EvidenceAssertion {
    public TransactionPlacementOracle {if(transactionalId.isBlank() || broker<0 || before.isBlank() || after.isBlank() || before.equals(after))throw new IllegalArgumentException("invalid transaction placement");}
    @Override public String name(){return "transaction placement "+transactionalId+" on "+broker;}
    @Override public List<WitnessRequirement> witnesses(){return List.of(before,after).stream().map(n->new WitnessRequirement(n,"topology",ConsistencyGuarantee.AT_LEAST_FRONTIER)).toList();}
    @Override public Set<CapabilityRequirement> requires(){var r=new java.util.HashSet<>(EvidenceAssertion.super.requires());r.add(new CapabilityRequirement(new CapabilityId("state.field.topology.transaction-coordinator")));return Set.copyOf(r);}
    @Override public AssertionResult evaluate(Evidence e){
        if(GroupTrafficOracle.frontier(e,before)>GroupTrafficOracle.frontier(e,after))throw new AssertionEvidenceException("reversed transaction placement window");
        return CoordinatorLookupOracle.coordinator(e,before,CoordinatorKind.TRANSACTION,transactionalId)==broker && CoordinatorLookupOracle.coordinator(e,after,CoordinatorKind.TRANSACTION,transactionalId)==broker?AssertionResult.pass(name()):AssertionResult.fail(name(),"transaction placement differs");
    }
}
