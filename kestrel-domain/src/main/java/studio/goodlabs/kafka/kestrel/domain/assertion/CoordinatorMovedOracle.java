// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.capability.*;
import studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee;

/** A transaction coordinator changed between independent topology witnesses. */
public record CoordinatorMovedOracle(String transactionalId,String before,String after) implements EvidenceAssertion {
    public CoordinatorMovedOracle {if(transactionalId.isBlank() || before.isBlank() || after.isBlank() || before.equals(after))throw new IllegalArgumentException("invalid coordinator movement window");}
    @Override public String name(){return "transaction coordinator moved "+transactionalId;}
    @Override public List<WitnessRequirement> witnesses(){return List.of(before,after).stream().map(n->new WitnessRequirement(n,"topology",ConsistencyGuarantee.AT_LEAST_FRONTIER)).toList();}
    @Override public Set<CapabilityRequirement> requires(){var r=new LinkedHashSet<>(EvidenceAssertion.super.requires());r.add(new CapabilityRequirement(new CapabilityId("state.field.topology.transaction-coordinator")));return Set.copyOf(r);}
    @Override public AssertionResult evaluate(Evidence e){if(GroupTrafficOracle.frontier(e,before)>GroupTrafficOracle.frontier(e,after))throw new AssertionEvidenceException("reversed movement witnesses");return CoordinatorRouteOracle.transactionCoordinator(e,before,transactionalId)!=CoordinatorRouteOracle.transactionCoordinator(e,after,transactionalId)?AssertionResult.pass(name()):AssertionResult.fail(name(),"coordinator unchanged");}
}
