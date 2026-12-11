// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import studio.goodlabs.kafka.kestrel.domain.kafka.CoordinatorKind;
import studio.goodlabs.kafka.kestrel.domain.kafka.CoordinatorRoute;

import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.capability.*;
import studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee;

/** An isolated exact InitProducerID v1 operation on a dynamically bound coordinator route.
 * V1 carries no producer tuple; do not infer one or claim actor-to-connection identity. */
public record CoordinatorInitOracle(String actor,ActionRef action,String before,String after,ActionRef lookup,String key,CoordinatorRoute route,int expectedError) implements EvidenceAssertion, ActionReferences {
    @Override public List<ActionRef> references(){return List.of(action,lookup);}
    @Override public List<ActionRef> inPlanOrder(){return List.of(lookup,action);}
    public CoordinatorInitOracle {
        Objects.requireNonNull(route);
        if(actor.isBlank() || before.isBlank() || after.isBlank() || before.equals(after) || key.isBlank() || expectedError<0 || expectedError>Short.MAX_VALUE)throw new IllegalArgumentException("invalid InitProducerID route assertion");
    }
    @Override public String name(){return "coordinator InitProducerID "+actor+"/"+action;}
    @Override public boolean requiresWorkload(){return true;}
    @Override public List<WitnessRequirement> witnesses(){return List.of(before,after).stream().map(n->new WitnessRequirement(n,"topology",ConsistencyGuarantee.AT_LEAST_FRONTIER)).toList();}
    @Override public Set<CapabilityRequirement> requires(){var r=new LinkedHashSet<>(EvidenceAssertion.super.requires());r.add(new CapabilityRequirement(new CapabilityId("state.field.topology.transaction-coordinator")));for(var c:List.of(ObservationCapabilities.REQUEST_OBSERVED,ObservationCapabilities.RESPONSE_WRITTEN,ObservationCapabilities.RESPONSE_ERRORS))r.add(new CapabilityRequirement(c));return Set.copyOf(r);}
    @Override public AssertionResult evaluate(Evidence e){
        var report=e.workload(CoordinatorDiscoveryReport.class);var init=report.init(actor,action);var found=report.lookup(actor,lookup);var selected=found.key(key);
        int a=CoordinatorLookupOracle.coordinator(e,before,CoordinatorKind.TRANSACTION,key),b=CoordinatorLookupOracle.coordinator(e,after,CoordinatorKind.TRANSACTION,key);
        if(found.kind()!=CoordinatorKind.TRANSACTION || selected.error()!=0 || selected.node()!=a || a!=b || !init.lookup().equals(lookup.id()) || !init.key().equals(key) || init.error()!=expectedError)return fail("InitProducerID binding or placement differs");
        var brokers=CoordinatorLookupOracle.topology(e,before).brokers();int node=a;
        if(!brokers.equals(CoordinatorLookupOracle.topology(e,after).brokers()))return fail("broker directory changed within Init window");
        if(route==CoordinatorRoute.OTHER){if(brokers.size()!=2)return fail("other route requires two brokers");node=brokers.stream().filter(n->n!=a).findFirst().orElseThrow();}
        if(init.node()!=node || route==CoordinatorRoute.ADVERTISED && !init.endpoint().equals(selected.endpoint()) || route==CoordinatorRoute.OTHER && init.endpoint().equals(selected.endpoint()))return fail("InitProducerID did not use selected route");
        var requests=CoordinatorLookupOracle.requests(e,before,after,22);
        if(requests.size()!=1 || requests.get(0).version()!=1 || requests.get(0).broker()!=node)return fail("expected one isolated InitProducerID v1 on selected broker");
        return CoordinatorLookupOracle.top(CoordinatorLookupOracle.answer(e,requests.get(0)))==expectedError?AssertionResult.pass(name()):fail("backend InitProducerID verdict differs");
    }
    private AssertionResult fail(String reason){return AssertionResult.fail(name(),reason);}
}
