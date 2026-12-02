// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.capability.*;
import studio.goodlabs.kafka.kestrel.domain.event.*;
import studio.goodlabs.kafka.kestrel.domain.state.*;

/** Independently proves a two-member classic group shrank to its surviving member,
 * with complete assignment and retained coordinator routing during the declared windows. */
public record GroupChurnOracle(String group, String topic, int partitions, String routingStart,
                               String before, String after, String topologyAfter, boolean requireRejoin) implements EvidenceAssertion {
    public GroupChurnOracle {
        if(group.isBlank() || topic.isBlank() || partitions<2 || partitions>256
                || Set.of(routingStart,before,after,topologyAfter).stream().anyMatch(String::isBlank))
            throw new IllegalArgumentException("invalid group churn specification");
    }
    @Override public String name() { return "group " + group + " retains coordinator and surviving member"; }
    @Override public List<WitnessRequirement> witnesses() {
        return List.of(new WitnessRequirement(routingStart,"topology",ConsistencyGuarantee.AT_LEAST_FRONTIER),
                new WitnessRequirement(before,"group-state",ConsistencyGuarantee.AT_LEAST_FRONTIER),
                new WitnessRequirement(after,"group-state",ConsistencyGuarantee.AT_LEAST_FRONTIER),
                new WitnessRequirement(topologyAfter,"topology",ConsistencyGuarantee.AT_LEAST_FRONTIER));
    }
    @Override public Set<CapabilityRequirement> requires() {
        var required=new LinkedHashSet<>(EvidenceAssertion.super.requires());
        for(var id:List.of(ObservationCapabilities.REQUEST_OBSERVED,ObservationCapabilities.GROUP_MEMBER,
                ObservationCapabilities.GROUPS,ObservationCapabilities.COORDINATOR_KEYS)) required.add(new CapabilityRequirement(id));
        required.add(new CapabilityRequirement(new CapabilityId("state.field.group-state.protocol")));
        return Set.copyOf(required);
    }
    @Override public AssertionResult evaluate(Evidence evidence) {
        var start=evidence.witness(routingStart); var first=evidence.witness(before);
        var last=evidence.witness(after); var end=evidence.witness(topologyAfter);
        long lo=frontier(start), split=frontier(first), done=frontier(last), hi=frontier(end);
        if(lo>split || split>done || done>hi || hi>evidence.trace().size()) throw new AssertionEvidenceException("unordered churn witnesses");
        var earlier=group(first); var later=group(last);
        if(!earlier.exists() || !later.exists() || !earlier.state().equalsIgnoreCase("stable") || !later.state().equalsIgnoreCase("stable"))
            return fail("group is not stable at both boundaries");
        if(earlier.members().size()!=2 || later.members().size()!=1 || !complete(earlier) || !complete(later)) return fail("assignment or membership is not complete and disjoint");
        if(earlier.members().stream().noneMatch(m->m.memberId().equals(later.members().get(0).memberId())) || later.epoch()<=earlier.epoch())
            return fail("remaining member did not survive a subsequent generation");
        int coordinator=coordinator(start);
        if(coordinator!=coordinator(end)) return fail("coordinator changed");
        boolean leave=false,join=false,sync=false;
        for(var event:evidence.trace()) {
            if(!(event instanceof ScenarioEvent.RequestObserved request) || request.sequence()<=lo || request.sequence()>hi) continue;
            int api=request.api().value();
            if(api==10 && request.sequence()>split) {
                var keys=request.details().coordinatorKeys().orElseThrow(()->new AssertionEvidenceException("unreported coordinator keys"));
                if(keys.completeKeys().isEmpty() || (request.version()>0 && keys.keyType().isEmpty())) throw new AssertionEvidenceException("incomplete coordinator lookup");
                if(keys.keyType().orElse(0)==0 && keys.completeKeys().orElseThrow().contains(group)) return fail("group coordinator rediscovered during churn");
            }
            if(api!=11 && api!=12 && api!=13 && api!=14) continue;
            boolean selected;
            if(api==13) {
                var groups=request.details().groups().orElseThrow(()->new AssertionEvidenceException("unreported LeaveGroup groups"));
                if(groups.completeGroups().isEmpty()) throw new AssertionEvidenceException("incomplete LeaveGroup groups");
                selected=groups.names(group);
            } else selected=request.groupMember().orElseThrow(()->new AssertionEvidenceException("unreported group identity")).groupId().equals(group);
            if(!selected) continue;
            if(request.broker()!=coordinator) return fail("group API " + api + " reached broker " + request.broker() + " instead of " + coordinator);
            if(request.sequence()>split && request.sequence()<=done) {
                if(api==13) leave=true;
                if(api==11 && leave) join=true;
                if(api==14 && join) sync=true;
            }
        }
        if(requireRejoin && !(leave && join && sync)) return fail("no explicit leave and subsequent join/sync in churn window");
        return AssertionResult.pass(name());
    }
    private AssertionResult fail(String reason) { return AssertionResult.fail(name(),reason); }
    private static long frontier(StateSnapshot snapshot) { return snapshot.frontier().orElseThrow(()->new AssertionEvidenceException("missing witness frontier")); }
    private StateValue.GroupStateValue group(StateSnapshot snapshot) {
        if(!(snapshot.query() instanceof StateQuery.GroupState q) || !q.group().equals(group)
                || !(snapshot.answer() instanceof StateAnswer.Present p) || !(p.value() instanceof StateValue.GroupStateValue g))
            throw new AssertionEvidenceException("wrong group-state witness");
        if(g.protocol().isEmpty() || !g.protocol().get().equals("classic")) throw new AssertionEvidenceException("not a classic group");
        return g;
    }
    private int coordinator(StateSnapshot snapshot) {
        if(!(snapshot.answer() instanceof StateAnswer.Present p) || !(p.value() instanceof StateValue.TopologyValue t)) throw new AssertionEvidenceException("missing topology witness");
        var matches=t.coordinators().stream().filter(c->c.group().equals(group)).toList();
        if(matches.size()!=1 || matches.get(0).coordinator()<0) throw new AssertionEvidenceException("missing group coordinator");
        return matches.get(0).coordinator();
    }
    private boolean complete(StateValue.GroupStateValue state) {
        Set<String> members=new HashSet<>(); Set<Integer> assigned=new HashSet<>();
        for(var member:state.members()) {
            if(member.memberId().isEmpty() || !members.add(member.memberId()) || member.assignment().values().stream().allMatch(Set::isEmpty)) return false;
            for(var entry:member.assignment().entrySet()) {
                if(!entry.getKey().equals(topic)) return false;
                for(int partition:entry.getValue()) if(partition<0 || partition>=partitions || !assigned.add(partition)) return false;
            }
        }
        return assigned.size()==partitions;
    }
}
