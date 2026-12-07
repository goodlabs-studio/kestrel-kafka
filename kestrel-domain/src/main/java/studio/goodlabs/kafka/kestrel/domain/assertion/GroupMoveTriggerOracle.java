// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.capability.*;
import studio.goodlabs.kafka.kestrel.domain.event.*;
import studio.goodlabs.kafka.kestrel.domain.fault.*;
import studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee;
/** A named group's request actually triggers its own coordinator move between independent frontiers. */
public record GroupMoveTriggerOracle(String group,int api,String before,String after,RuleId rule) implements EvidenceAssertion {
    public GroupMoveTriggerOracle {Objects.requireNonNull(rule);if(group.isBlank() || !Set.of(12,28).contains(api) || before.isBlank() || after.isBlank() || before.equals(after))throw new IllegalArgumentException("invalid group move trigger");}
    @Override public String name(){return "group move triggered by API "+api+" for "+group;}
    @Override public List<WitnessRequirement> witnesses(){return List.of(before,after).stream().map(n->new WitnessRequirement(n,"topology",ConsistencyGuarantee.AT_LEAST_FRONTIER)).toList();}
    @Override public Set<CapabilityRequirement> requires(){var c=new HashSet<>(EvidenceAssertion.super.requires());for(var id:List.of(ObservationCapabilities.REQUEST_OBSERVED,ObservationCapabilities.GROUP_MEMBER,ObservationCapabilities.FAULT_APPLIED))c.add(new CapabilityRequirement(id));return Set.copyOf(c);}
    @Override public AssertionResult evaluate(Evidence e){long lo=GroupTrafficOracle.frontier(e,before),hi=GroupTrafficOracle.frontier(e,after);if(lo>=hi || hi>e.trace().size())throw new AssertionEvidenceException("invalid group move window");int old=GroupTrafficOracle.coordinator(e,before,group),next=GroupTrafficOracle.coordinator(e,after,group);if(old==next)return AssertionResult.fail(name(),"coordinator unchanged");var applied=e.trace().stream().filter(ScenarioEvent.FaultApplied.class::isInstance).map(ScenarioEvent.FaultApplied.class::cast).filter(f->f.ruleId().equals(rule)).toList();if(applied.size()!=1)return AssertionResult.fail(name(),"expected exactly one application");var f=applied.get(0);var requests=e.trace().stream().filter(ScenarioEvent.RequestObserved.class::isInstance).map(ScenarioEvent.RequestObserved.class::cast).filter(r->r.requestId().equals(f.requestId())).toList();if(requests.size()!=1 || requests.get(0).responseAttributionUnknown())throw new AssertionEvidenceException("missing or ambiguous trigger request");var r=requests.get(0);return r.api().value()==api && GroupTrafficOracle.names(r,group) && r.broker()==old && r.sequence()>lo && r.sequence()<f.sequence() && f.sequence()<=hi && f.phase()==RequestPhase.BEFORE_APPLY && f.actionKind().equals("apply-mutation")?AssertionResult.pass(name()):AssertionResult.fail(name(),"wrong trigger route, scope, phase or frontier");}
}
