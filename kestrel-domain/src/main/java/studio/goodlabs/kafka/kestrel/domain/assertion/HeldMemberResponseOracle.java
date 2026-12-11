// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.capability.*;
import studio.goodlabs.kafka.kestrel.domain.event.*;
import studio.goodlabs.kafka.kestrel.domain.fault.*;
import studio.goodlabs.kafka.kestrel.domain.state.*;
/** A genuine classic member answer survives removal on another connection, then is explicitly released and received. */
public record HeldMemberResponseOracle(String group,RuleId rule,String actor,ActionRef action,int api,String remover,ActionRef removal,String before,String held,String removed,String releaseAfter,String after,boolean replacement) implements EvidenceAssertion, ActionReferences {
    @Override public List<ActionRef> references(){return List.of(action,removal);}
    @Override public List<ActionRef> inPlanOrder(){return List.of(action,removal);}
    public HeldMemberResponseOracle {Objects.requireNonNull(rule);if(group.isBlank() || actor.isBlank() || remover.isBlank() || actor.equals(remover) || !Set.of(11,12).contains(api) || java.util.stream.Stream.of(before,held,removed,releaseAfter,after).anyMatch(String::isBlank) || before.equals(held) || held.equals(removed) || removed.equals(after) || replacement==removed.equals(releaseAfter))throw new IllegalArgumentException("invalid held member contract");}
    @Override public String name(){return "genuine held member response after retirement "+rule.value();}
    @Override public boolean requiresWorkload(){return true;}
    @Override public List<WitnessRequirement> witnesses(){return java.util.stream.Stream.of(before,held,removed,releaseAfter,after).distinct().map(n->new WitnessRequirement(n,"group-state",ConsistencyGuarantee.AT_LEAST_FRONTIER)).toList();}
    @Override public Set<CapabilityRequirement> requires(){var c=new HashSet<>(EvidenceAssertion.super.requires());for(var id:List.of(ObservationCapabilities.REQUEST_OBSERVED,ObservationCapabilities.GROUP_MEMBER,ObservationCapabilities.REQUEST_CONNECTION,ObservationCapabilities.RESPONSE_WRITTEN,ObservationCapabilities.RESPONSE_ERRORS,ObservationCapabilities.FAULT_APPLIED,ObservationCapabilities.RESPONSE_WITHHELD,ObservationCapabilities.RESPONSE_RELEASED))c.add(new CapabilityRequirement(id));return Set.copyOf(c);}
    @Override public AssertionResult evaluate(Evidence e){
        long lo=GroupTrafficOracle.frontier(e,before),h=GroupTrafficOracle.frontier(e,held),rm=GroupTrafficOracle.frontier(e,removed),pre=GroupTrafficOracle.frontier(e,releaseAfter),hi=GroupTrafficOracle.frontier(e,after);if(lo<0 || lo>=h || h>=rm || rm>pre || pre>=hi || hi>e.trace().size())throw new AssertionEvidenceException("invalid held member frontiers");
        String old=MemberRequestOracle.sole(e,before,group);if(!old.equals(MemberRequestOracle.sole(e,held,group)) || !MemberRequestOracle.state(e,removed,group).members().isEmpty())return fail("member not retained then removed");
        if(replacement){var next=MemberRequestOracle.sole(e,releaseAfter,group);if(next.equals(old) || MemberRequestOracle.state(e,releaseAfter,group).epoch()<=MemberRequestOracle.state(e,before,group).epoch() || !next.equals(MemberRequestOracle.sole(e,after,group)))return fail("replacement not a later distinct member");}else if(!MemberRequestOracle.state(e,after,group).members().isEmpty())return fail("late answer resurrected member");
        var receipts=e.workload(OutstandingRequestReport.class);var late=receipts.member(actor,action);var leave=receipts.member(remover,removal);
        if(!late.member().equals(old) || !leave.member().equals(old) || late.error()!=0 || leave.error()!=0 || leave.generation().isPresent())return fail("wrong member or response receipt");
        if(api==11 && (!late.joinedMember().equals(old) || late.joinedGeneration().orElse(-1)!=MemberRequestOracle.state(e,held,group).epoch() || late.generation().isPresent()) || api==12 && (late.generation().orElse(-1)!=MemberRequestOracle.state(e,before,group).epoch() || late.joinedGeneration().isPresent()))return fail("wrong held generation receipt");
        var r=MemberRequestOracle.request(e,group,api,late,lo,h);var departure=MemberRequestOracle.request(e,group,13,leave,h,rm);if(r.connection().equals(departure.connection()) || r.broker()!=departure.broker())return fail("removal not on independent coordinator connection");
        MemberRequestOracle.response(e,departure,0,rm);
        var fs=e.trace().stream().filter(ScenarioEvent.FaultApplied.class::isInstance).map(ScenarioEvent.FaultApplied.class::cast).filter(f->f.ruleId().equals(rule)).toList();if(fs.size()!=1)return fail("missing unique hold application");var f=fs.get(0);
        if(!f.requestId().equals(r.requestId()) || f.phase()!=RequestPhase.BEFORE_SEND || !f.actionKind().equals("withhold-response") || f.sequence()<=r.sequence() || f.sequence()>h)return fail("wrong held member fault");
        var holds=e.trace().stream().filter(ScenarioEvent.ResponseWithheld.class::isInstance).map(ScenarioEvent.ResponseWithheld.class::cast).filter(x->x.ruleId().equals(rule)).toList();if(holds.size()!=1)return fail("missing unique retained answer");var hold=holds.get(0);if(!hold.requestId().equals(r.requestId()) || hold.sequence()<=f.sequence() || hold.sequence()>h || !hold.causedBy().equals(Optional.of(f.eventId())))return fail("wrong retained answer");
        var releases=e.trace().stream().filter(ScenarioEvent.ResponseReleased.class::isInstance).map(ScenarioEvent.ResponseReleased.class::cast).filter(x->x.holdId().equals(hold.holdId())).toList();if(releases.size()!=1)return fail("missing unique release");var release=releases.get(0);
        if(!release.requestId().equals(r.requestId()) || release.sequence()<=pre || release.sequence()>hi || release.state()!=HoldState.RELEASED || release.cause()!=HoldCause.RELEASE_REQUESTED || !release.causedBy().equals(Optional.of(hold.eventId())))return fail("answer was not released after retirement");
        return MemberRequestOracle.response(e,r,0,hi).sequence()>release.sequence()?AssertionResult.pass(name()):fail("answer preceded explicit release");
    }
    private AssertionResult fail(String why){return AssertionResult.fail(name(),why);}
}
