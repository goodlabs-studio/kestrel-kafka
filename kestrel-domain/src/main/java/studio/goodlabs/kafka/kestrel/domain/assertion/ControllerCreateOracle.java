// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.capability.*;
import studio.goodlabs.kafka.kestrel.domain.event.*;
import studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee;
/** Establish the successful native creation at the named receiving broker, not just the client hook's route claim. */
public record ControllerCreateOracle(String actor,ActionRef action,String before,String after,int receiving,int nativeController) implements EvidenceAssertion, ActionReferences {
    @Override public List<ActionRef> references(){return List.of(action);}
    public ControllerCreateOracle {if(actor.isBlank()||before.isBlank()||after.isBlank()||before.equals(after)||receiving<0||nativeController<0)throw new IllegalArgumentException("invalid controller create assertion");}
    @Override public String name(){return "controller creation "+actor+"/"+action+" via "+receiving;}
    @Override public boolean requiresWorkload(){return true;}
    @Override public List<WitnessRequirement> witnesses(){return List.of(new WitnessRequirement(before,"partition-offsets",ConsistencyGuarantee.AT_LEAST_FRONTIER),new WitnessRequirement(after,"partition-offsets",ConsistencyGuarantee.AT_LEAST_FRONTIER));}
    @Override public Set<CapabilityRequirement> requires(){var s=new HashSet<>(EvidenceAssertion.super.requires());for(var id:List.of(ObservationCapabilities.REQUEST_OBSERVED,ObservationCapabilities.RESPONSE_WRITTEN,ObservationCapabilities.RESPONSE_ERRORS,ObservationCapabilities.CONTROLLER_REQUEST_DELEGATED))s.add(new CapabilityRequirement(id));return Set.copyOf(s);}
    @Override public AssertionResult evaluate(Evidence e){
        var claim=e.workload(ControllerExchangeReport.class).receipt(actor,action);
        if(claim.broker()!=receiving||claim.createdTopic().isBlank()||claim.attempts()<1)return fail("wrong native receipt");
        long lo=GroupTrafficOracle.frontier(e,before),hi=GroupTrafficOracle.frontier(e,after);
        if(lo>=hi||hi>e.trace().size())throw new AssertionEvidenceException("invalid controller window");
        var responses=e.trace().stream().filter(ScenarioEvent.ResponseWritten.class::isInstance).map(ScenarioEvent.ResponseWritten.class::cast).toList();
        var delegates=e.trace().stream().filter(ScenarioEvent.ControllerRequestDelegated.class::isInstance).map(ScenarioEvent.ControllerRequestDelegated.class::cast).toList();
        var success=new ArrayList<ScenarioEvent.RequestObserved>();int requests=0;
        for(var event:e.trace())if(event instanceof ScenarioEvent.RequestObserved r&&r.api().value()==19&&r.sequence()>lo&&r.sequence()<=hi){
            requests++;var answers=responses.stream().filter(w->w.requestId().equals(r.requestId())).toList();
            if(r.responseAttributionUnknown()||answers.size()!=1||answers.get(0).sequence()<=r.sequence()||answers.get(0).sequence()>hi)throw new AssertionEvidenceException("missing or ambiguous controller response");
            var w=answers.get(0);var errors=w.errors().flatMap(ResponseErrors::completeEntities).orElseThrow(()->new AssertionEvidenceException("missing complete topic verdicts"));
            if(errors.stream().anyMatch(x->x.entity().equals(new ResponseErrors.Entity.Topic(new TopicReference.Resolved(claim.createdTopic())))&&x.error().value()==0)){
                if(errors.size()!=1||w.errors().orElseThrow().topLevel().map(x->x.value()!=0).orElse(false)||r.broker()!=receiving)return fail("created topic response has wrong entity count or receiving broker");
                var d=delegates.stream().filter(x->x.requestId().equals(r.requestId())).toList();
                if(receiving==nativeController?!d.isEmpty():d.size()!=1||d.get(0).apiKey()!=19||d.get(0).fromBroker()!=receiving||d.get(0).toBroker()!=nativeController||!d.get(0).causedBy().equals(Optional.of(r.eventId()))||d.get(0).sequence()<=r.sequence()||d.get(0).sequence()>=w.sequence())return fail("incorrect native controller delegation");
                success.add(r);
            }
        }
        return success.size()==1&&(claim.attempts()!=1||requests==1)?AssertionResult.pass(name()):fail("expected exactly one attributable successful creation of the reported topic");
    }
    private AssertionResult fail(String why){return AssertionResult.fail(name(),why);}
}
