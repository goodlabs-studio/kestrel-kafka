// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.capability.*;
import studio.goodlabs.kafka.kestrel.domain.event.*;
import studio.goodlabs.kafka.kestrel.domain.state.*;

/** Expiry window starts at the first recorded coordinator connection close caused by its outage. */
public record GroupOutageOracle(String group,String before,String expired,String route) implements EvidenceAssertion {
    public GroupOutageOracle {if(group.isBlank() || before.isBlank() || expired.isBlank() || route.isBlank() || before.equals(expired))throw new IllegalArgumentException("invalid outage window");}
    @Override public String name(){return "member expires during observed coordinator outage "+group;}
    @Override public List<WitnessRequirement> witnesses(){return List.of(new WitnessRequirement(before,"group-state",ConsistencyGuarantee.AT_LEAST_FRONTIER),new WitnessRequirement(expired,"group-state",ConsistencyGuarantee.AT_LEAST_FRONTIER),new WitnessRequirement(route,"topology",ConsistencyGuarantee.AT_LEAST_FRONTIER));}
    @Override public Set<CapabilityRequirement> requires(){var c=new HashSet<>(EvidenceAssertion.super.requires());for(var x:List.of(ObservationCapabilities.REQUEST_OBSERVED,ObservationCapabilities.REQUEST_CONNECTION,ObservationCapabilities.GROUP_MEMBER,ObservationCapabilities.CONNECTION_CLOSED,ObservationCapabilities.CONNECTION_CLOSED_CONNECTION))c.add(new CapabilityRequirement(x));return Set.copyOf(c);}
    @Override public AssertionResult evaluate(Evidence e){
        var initial=state(e,before);var terminal=state(e,expired);
        if(!initial.exists() || initial.members().size()!=1 || !terminal.members().isEmpty())return AssertionResult.fail(name(),"not a sole-member to empty transition");
        String member=initial.members().get(0).memberId();if(member.isBlank())throw new AssertionEvidenceException("missing old member identity");
        long lo=GroupTrafficOracle.frontier(e,route),hi=GroupTrafficOracle.frontier(e,expired),premise=GroupTrafficOracle.frontier(e,before);
        if(premise>lo || lo>=hi || hi>e.trace().size())throw new AssertionEvidenceException("invalid outage frontier");
        int broker=GroupTrafficOracle.coordinator(e,route,group);var connections=new HashMap<ConnectionId,Integer>();long start=Long.MAX_VALUE;boolean heartbeat=false;
        for(var event:e.trace()){
            if(event.sequence()>hi)break;
            if(event instanceof ScenarioEvent.RequestObserved r){
                var connection=r.connection().orElseThrow(()->new AssertionEvidenceException("missing request connection"));var old=connections.putIfAbsent(connection,r.broker());if(old!=null && old!=r.broker())throw new AssertionEvidenceException("connection changed broker");
                if(r.api().value()==12 && GroupTrafficOracle.names(r,group) && r.groupMember().orElseThrow().memberId().orElseThrow(()->new AssertionEvidenceException("missing Heartbeat member")).equals(member)){
                    if(r.sequence()>start)return AssertionResult.fail(name(),"old member heartbeat after outage began");
                    if(r.sequence()<=lo && r.broker()==broker)heartbeat=true;
                }
            }else if(event instanceof ScenarioEvent.ConnectionClosed c && c.sequence()>lo && c.reason()==ConnectionCloseReason.BROKER_UNAVAILABLE && Objects.equals(connections.get(c.connection().orElseThrow(()->new AssertionEvidenceException("missing outage connection"))),broker))start=Math.min(start,c.sequence());
        }
        return heartbeat && start!=Long.MAX_VALUE?AssertionResult.pass(name()):AssertionResult.fail(name(),"missing old heartbeat or observed coordinator outage");
    }
    private StateValue.GroupStateValue state(Evidence e,String n){if(!(e.witness(n).answer() instanceof StateAnswer.Present p) || !(p.value() instanceof StateValue.GroupStateValue g) || !g.group().equals(group))throw new AssertionEvidenceException("wrong group witness "+n);return g;}
}
