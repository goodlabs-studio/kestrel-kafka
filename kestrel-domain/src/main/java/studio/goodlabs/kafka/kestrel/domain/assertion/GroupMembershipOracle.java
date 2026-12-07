// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.capability.*;
import studio.goodlabs.kafka.kestrel.domain.event.*;
import studio.goodlabs.kafka.kestrel.domain.state.*;

/** Membership facts from independent state witnesses. For stable raw members, tie the sole member
 * to the member identity carried on the last SyncGroup or Heartbeat after a named window boundary. */
public record GroupMembershipOracle(String group,String witness,int count,String previous,Relation relation,String heartbeatAfter) implements EvidenceAssertion {
    public enum Relation { ANY, SAME, DISJOINT }
    public GroupMembershipOracle {
        if(group.isBlank() || witness.isBlank() || count<0 || previous==null || heartbeatAfter==null || relation==null
                || (relation==Relation.ANY)!=previous.isEmpty() || !heartbeatAfter.isEmpty() && count!=1) throw new IllegalArgumentException("invalid membership expectation");
    }
    @Override public String name() { return "group "+group+" members at "+witness+" = "+count+" "+relation; }
    @Override public List<WitnessRequirement> witnesses() {
        var r=new ArrayList<WitnessRequirement>(); r.add(new WitnessRequirement(witness,"group-state",ConsistencyGuarantee.AT_LEAST_FRONTIER));
        if(!previous.isEmpty()) r.add(new WitnessRequirement(previous,"group-state",ConsistencyGuarantee.AT_LEAST_FRONTIER));
        if(!heartbeatAfter.isEmpty()) r.add(new WitnessRequirement(heartbeatAfter,"topology",ConsistencyGuarantee.AT_LEAST_FRONTIER));
        return List.copyOf(r);
    }
    @Override public Set<CapabilityRequirement> requires() {
        var r=new LinkedHashSet<>(EvidenceAssertion.super.requires());
        if(!heartbeatAfter.isEmpty()) r.add(new CapabilityRequirement(ObservationCapabilities.GROUP_MEMBER));
        return Set.copyOf(r);
    }
    @Override public AssertionResult evaluate(Evidence evidence) {
        var g=state(evidence,witness); var members=ids(g);
        if(members.size()!=count || count>0 && (!g.exists() || !g.state().equalsIgnoreCase("stable"))) return fail("unexpected group state "+g.state()+" members "+members);
        long hi=GroupTrafficOracle.frontier(evidence,witness);
        if(!previous.isEmpty()) {
            if(GroupTrafficOracle.frontier(evidence,previous)>hi) throw new AssertionEvidenceException("membership witness order");
            var earlier=ids(state(evidence,previous));
            if(relation==Relation.SAME && !earlier.equals(members) || relation==Relation.DISJOINT && !Collections.disjoint(earlier,members)) return fail("unexpected membership transition");
        }
        if(!heartbeatAfter.isEmpty()) {
            long lo=GroupTrafficOracle.frontier(evidence,heartbeatAfter); if(lo>hi) throw new AssertionEvidenceException("invalid heartbeat window");
            String last=null;
            for(var event:evidence.trace()) if(event instanceof ScenarioEvent.RequestObserved r && r.sequence()>lo && r.sequence()<=hi && (r.api().value()==12 || r.api().value()==14) && GroupTrafficOracle.names(r,group))
                last=r.groupMember().orElseThrow().memberId().orElseThrow(()->new AssertionEvidenceException("member identity missing"));
            if(last==null || !members.equals(Set.of(last))) return fail("sole member is not the observed member");
        }
        return AssertionResult.pass(name());
    }
    private StateValue.GroupStateValue state(Evidence e,String name) {
        if(!(e.witness(name).answer() instanceof StateAnswer.Present p) || !(p.value() instanceof StateValue.GroupStateValue g) || !g.group().equals(group)) throw new AssertionEvidenceException("wrong group witness "+name);
        return g;
    }
    private static Set<String> ids(StateValue.GroupStateValue g) {
        var ids=new HashSet<String>(); for(var m:g.members()) if(m.memberId().isBlank() || !ids.add(m.memberId())) throw new AssertionEvidenceException("invalid member identity"); return ids;
    }
    private AssertionResult fail(String reason) { return AssertionResult.fail(name(),reason); }
}
