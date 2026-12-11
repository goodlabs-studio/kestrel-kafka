// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.capability.*;
import studio.goodlabs.kafka.kestrel.domain.event.*;
import studio.goodlabs.kafka.kestrel.domain.state.*;
/** Independent attribution of a bound classic member request and its actual client receipt. */
public record MemberRequestOracle(String group,String actor,ActionRef action,int api,int error,String before,String after,String memberWitness,String generationWitness,String joinedWitness) implements EvidenceAssertion, ActionReferences {
    @Override public List<ActionRef> references(){return List.of(action);}
    public MemberRequestOracle {if(group.isBlank() || actor.isBlank() || !Set.of(11,12,13).contains(api) || error<0 || error>Short.MAX_VALUE || before.isBlank() || after.isBlank() || before.equals(after) || memberWitness.isBlank() || (api==12)!=!generationWitness.isEmpty() || (api==11 && error==0)!=!joinedWitness.isEmpty())throw new IllegalArgumentException("invalid member request assertion");}
    @Override public String name(){return "member request "+actor+"/"+action;}
    @Override public boolean requiresWorkload(){return true;}
    @Override public List<WitnessRequirement> witnesses(){return java.util.stream.Stream.of(before,after,memberWitness,generationWitness,joinedWitness).filter(n->!n.isEmpty()).distinct().map(n->new WitnessRequirement(n,"group-state",ConsistencyGuarantee.AT_LEAST_FRONTIER)).toList();}
    @Override public Set<CapabilityRequirement> requires(){var c=new HashSet<>(EvidenceAssertion.super.requires());for(var id:List.of(ObservationCapabilities.REQUEST_OBSERVED,ObservationCapabilities.GROUP_MEMBER,ObservationCapabilities.REQUEST_CONNECTION,ObservationCapabilities.RESPONSE_WRITTEN,ObservationCapabilities.RESPONSE_ERRORS))c.add(new CapabilityRequirement(id));return Set.copyOf(c);}
    static StateValue.GroupStateValue state(Evidence e,String n,String group){var w=e.witness(n);if(!(w.query() instanceof StateQuery.GroupState q) || !q.group().equals(group) || !(w.answer() instanceof StateAnswer.Present p) || !(p.value() instanceof StateValue.GroupStateValue g) || !g.group().equals(group))throw new AssertionEvidenceException("wrong group witness "+n);return g;}
    static String sole(Evidence e,String n,String group){var s=state(e,n,group);if(!s.exists() || s.members().size()!=1 || s.members().get(0).memberId().isBlank())throw new AssertionEvidenceException("missing sole member at "+n);return s.members().get(0).memberId();}
    static ScenarioEvent.RequestObserved request(Evidence e,String group,int api,OutstandingRequestReport.Member receipt,long lo,long hi){
        var matched=e.trace().stream().filter(ScenarioEvent.RequestObserved.class::isInstance).map(ScenarioEvent.RequestObserved.class::cast).filter(r->r.api().value()==api && r.sequence()>lo && r.sequence()<=hi).filter(r->{var m=r.groupMember().orElseThrow(()->new AssertionEvidenceException("missing member attribution"));return m.groupId().equals(group) && m.memberId().equals(Optional.of(receipt.member())) && m.generation().equals(receipt.generation());}).toList();
        if(matched.size()!=1 || matched.get(0).connection().isEmpty() || matched.get(0).responseAttributionUnknown() || matched.get(0).version()!=switch(api){case 11->5;case 12->3;case 13->2;default->-1;})throw new AssertionEvidenceException("missing or ambiguous exact member request");return matched.get(0);
    }
    static ScenarioEvent.ResponseWritten response(Evidence e,ScenarioEvent.RequestObserved r,int code,long hi){var answers=e.trace().stream().filter(ScenarioEvent.ResponseWritten.class::isInstance).map(ScenarioEvent.ResponseWritten.class::cast).filter(v->v.requestId().equals(r.requestId())).toList();if(answers.size()!=1 || answers.get(0).sequence()<=r.sequence() || answers.get(0).sequence()>hi || !answers.get(0).connection().equals(r.connection()))throw new AssertionEvidenceException("missing or unordered member answer");var errors=answers.get(0).errors().orElseThrow(()->new AssertionEvidenceException("missing member answer error"));if(errors.topLevel().map(x->(int)x.value()).orElse(-1)!=code || !errors.completeEntities().orElseThrow(()->new AssertionEvidenceException("truncated member answer")).isEmpty())throw new AssertionEvidenceException("wrong member answer code");return answers.get(0);}
    @Override public AssertionResult evaluate(Evidence e){var receipt=e.workload(OutstandingRequestReport.class).member(actor,action);long lo=GroupTrafficOracle.frontier(e,before),hi=GroupTrafficOracle.frontier(e,after);if(lo<0 || hi<=lo || hi>e.trace().size())throw new AssertionEvidenceException("invalid member window");
        if(!receipt.member().equals(sole(e,memberWitness,group)) || receipt.error()!=error || (api==12?receipt.generation().orElse(-1)!=state(e,generationWitness,group).epoch():receipt.generation().isPresent()))return fail("member or generation differs from independent state");
        if(!joinedWitness.isEmpty() && (!receipt.joinedMember().equals(sole(e,joinedWitness,group)) || receipt.joinedGeneration().orElse(-1)!=state(e,joinedWitness,group).epoch()))return fail("Join answer identity or generation differs from applied state");
        if(joinedWitness.isEmpty() && receipt.joinedGeneration().isPresent())return fail("unexpected joined identity");
        var r=request(e,group,api,receipt,lo,hi);response(e,r,error,hi);return AssertionResult.pass(name());}
    private AssertionResult fail(String why){return AssertionResult.fail(name(),why);}
}
