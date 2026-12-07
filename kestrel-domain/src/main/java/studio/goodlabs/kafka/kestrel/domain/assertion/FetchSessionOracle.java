// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package studio.goodlabs.kafka.kestrel.domain.assertion;

import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.capability.*;
import studio.goodlabs.kafka.kestrel.domain.event.*;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;

/** Single Fetch stream in an isolated scenario, not an actor-to-connection attribution claim.
 * The runner supplies the complete trace. Match request and response by identity, not by timing.
 * Rebuild starts after the fault application (response recording may follow a subsequent admission). */
public record FetchSessionOracle(int broker, Optional<RuleId> fault, OptionalInt errorCode) implements ProtocolAssertion {
    public FetchSessionOracle {
        Objects.requireNonNull(fault); Objects.requireNonNull(errorCode);
        if(broker<0 || fault.isPresent()!=errorCode.isPresent() || errorCode.isPresent() && !Set.of(70,71,106).contains(errorCode.getAsInt()))
            throw new IllegalArgumentException("invalid Fetch session recovery expectation");
    }
    @Override public String name(){return "fetch-session-on-"+broker+fault.map(r->"-rebuild-"+r.value()).orElse("-reuse");}
    @Override public Set<CapabilityRequirement> requires(){
        var c=new HashSet<CapabilityRequirement>();
        for(var x:List.of(CoreCapabilities.OBSERVATION,ObservationCapabilities.REQUEST_OBSERVED,ObservationCapabilities.FETCH_SESSION)) c.add(new CapabilityRequirement(x));
        if(fault.isPresent()) for(var x:List.of(ObservationCapabilities.RULE_ARMED,ObservationCapabilities.FAULT_APPLIED,ObservationCapabilities.RESPONSE_WRITTEN,ObservationCapabilities.RESPONSE_ERRORS)) c.add(new CapabilityRequirement(x));
        return Set.copyOf(c);
    }
    @Override public AssertionResult evaluate(List<ScenarioEvent> trace){
        var requests=trace.stream().filter(ScenarioEvent.RequestObserved.class::isInstance).map(ScenarioEvent.RequestObserved.class::cast).filter(r->r.api().value()==1).toList();
        if(requests.isEmpty())return fail("no Fetch observed");
        var byId=new HashMap<RequestId,ScenarioEvent.RequestObserved>();
        for(var r:requests){
            if(r.version()<7 || r.fetchSession().isEmpty() || byId.put(r.requestId(),r)!=null) return fail("missing or ambiguous Fetch session fields");
            if(r.broker()!=broker)return fail("Fetch routed to unexpected broker "+r.broker());
        }
        if(!FetchSessionEvidence.initial(requests.get(0)))return fail("first Fetch did not open a new session");
        if(requests.stream().noneMatch(FetchSessionEvidence::incremental))return fail("no incremental Fetch observed");
        if(fault.isEmpty())return AssertionResult.pass(name());
        var arms=trace.stream().filter(ScenarioEvent.RuleArmed.class::isInstance).map(ScenarioEvent.RuleArmed.class::cast).filter(r->r.ruleId().equals(fault.orElseThrow())).toList();
        var applications=trace.stream().filter(ScenarioEvent.FaultApplied.class::isInstance).map(ScenarioEvent.FaultApplied.class::cast).filter(r->r.ruleId().equals(fault.orElseThrow())).toList();
        if(arms.size()!=1 || applications.size()!=1)return fail("expected one arm and one applied session fault");
        var applied=applications.get(0); var request=byId.get(applied.requestId()); long armed=arms.get(0).sequence();
        if(applied.phase()!=studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase.BEFORE_APPLY || request==null || request.responseAttributionUnknown() || !FetchSessionEvidence.incremental(request) || request.sequence()>=applied.sequence() || applied.sequence()<=armed
                || requests.stream().noneMatch(r->r.sequence()<armed && FetchSessionEvidence.incremental(r)))return fail("fault did not break a previously established incremental session");
        if(errorCode.getAsInt()==106 && request.version()<13)return fail("topic-ID session error requires Fetch v13 or newer");
        var responses=trace.stream().filter(ScenarioEvent.ResponseWritten.class::isInstance).map(ScenarioEvent.ResponseWritten.class::cast).filter(r->r.requestId().equals(applied.requestId())).toList();
        if(responses.size()!=1 || responses.get(0).sequence()<=applied.sequence() || responses.get(0).errors().flatMap(ResponseErrors::topLevel).filter(c->c.value()==errorCode.getAsInt()).isEmpty())return fail("applied fault lacks one attributable top-level session error response");
        if(requests.stream().noneMatch(r->r.sequence()>applied.sequence() && FetchSessionEvidence.fullFetch(r)))return fail("no fresh session after fault");
        return AssertionResult.pass(name());
    }
    private AssertionResult fail(String detail){return AssertionResult.fail(name(),detail);}
}
