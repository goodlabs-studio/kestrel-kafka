// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.capability.*;
import studio.goodlabs.kafka.kestrel.domain.event.*;
import studio.goodlabs.kafka.kestrel.domain.state.*;

/** Route obligations for an independently witnessed group or transaction coordinator. */
public record CoordinatorRouteOracle(String key, boolean transactional, String topology, String from, String to, Set<Integer> apis) implements EvidenceAssertion {
    public CoordinatorRouteOracle {
        apis=Set.copyOf(apis);
        if(key.isBlank() || topology.isBlank() || from.isBlank() || to.isBlank() || from.equals(to) || apis.isEmpty() || !(transactional?Set.of(24,25,26):Set.of(11,14,28)).containsAll(apis)) throw new IllegalArgumentException("invalid coordinator route");
    }
    @Override public String name(){return "coordinator route "+key+" "+apis;}
    @Override public List<WitnessRequirement> witnesses(){return List.of(new WitnessRequirement(topology,"topology",ConsistencyGuarantee.AT_LEAST_FRONTIER),new WitnessRequirement(from,"partition-offsets",ConsistencyGuarantee.AT_LEAST_FRONTIER),new WitnessRequirement(to,"partition-offsets",ConsistencyGuarantee.AT_LEAST_FRONTIER));}
    @Override public Set<CapabilityRequirement> requires(){var c=new LinkedHashSet<>(EvidenceAssertion.super.requires()); if(transactional)c.add(new CapabilityRequirement(new CapabilityId("state.field.topology.transaction-coordinator"))); c.add(new CapabilityRequirement(ObservationCapabilities.REQUEST_OBSERVED));c.add(new CapabilityRequirement(transactional?ObservationCapabilities.PRODUCER_IDENTITY:ObservationCapabilities.GROUP_MEMBER));return Set.copyOf(c);}
    static int transactionCoordinator(Evidence e,String witness,String key) {
        var s=e.witness(witness);
        if(!(s.query() instanceof StateQuery.Topology q) || !q.transactionalIds().contains(key) || !(s.answer() instanceof StateAnswer.Present p) || !(p.value() instanceof StateValue.TopologyValue t)) throw new AssertionEvidenceException("missing transaction coordinator witness "+witness);
        var matches=t.transactionCoordinators().stream().filter(c->c.transactionalId().equals(key)).toList();
        if(matches.size()!=1 || !t.brokers().contains(matches.get(0).coordinator())) throw new AssertionEvidenceException("unknown or absent transaction coordinator "+key);
        return matches.get(0).coordinator();
    }
    @Override public AssertionResult evaluate(Evidence e){
        long lo=GroupTrafficOracle.frontier(e,from),hi=GroupTrafficOracle.frontier(e,to);
        if(lo>hi || hi>e.trace().size() || GroupTrafficOracle.frontier(e,topology)>lo) throw new AssertionEvidenceException("invalid coordinator route frontier");
        if(!(e.witness(topology).query() instanceof StateQuery.Topology q) || !(transactional?q.transactionalIds():q.groups()).contains(key)) throw new AssertionEvidenceException("wrong coordinator witness");
        int broker=transactional?transactionCoordinator(e,topology,key):GroupTrafficOracle.coordinator(e,topology,key); var seen=new HashSet<Integer>();
        for(var event:e.trace()) if(event instanceof ScenarioEvent.RequestObserved r && r.sequence()>lo && r.sequence()<=hi && apis.contains((int)r.api().value())) {
            boolean matches=transactional?r.producer().orElseThrow(()->new AssertionEvidenceException("missing transaction identity")).transactionalId().filter(key::equals).isPresent():r.groupMember().orElseThrow(()->new AssertionEvidenceException("missing group identity")).groupId().equals(key);
            if(!matches) continue;
            if(r.broker()!=broker) return AssertionResult.fail(name(),"wrong coordinator for API "+r.api().value());
            seen.add((int)r.api().value());
        }
        return seen.equals(apis)?AssertionResult.pass(name()):AssertionResult.fail(name(),"missing coordinator traffic "+seen);
    }
}
