// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.capability.*;
import studio.goodlabs.kafka.kestrel.domain.event.*;
import studio.goodlabs.kafka.kestrel.domain.fault.*;
/** Establishes the actual head hold, explicit release, and optional independent request answered while held.
 * Client FIFO and content observations are validated separately by the typed workload report. */
public record MetadataPipelineOracle(RuleId rule,String head,Optional<String> bystander) implements ProtocolAssertion {
    public MetadataPipelineOracle{Objects.requireNonNull(rule);Objects.requireNonNull(bystander);if(head.isBlank() || bystander.filter(t->t.isBlank() || t.equals(head)).isPresent())throw new IllegalArgumentException("invalid pipeline hold scope");}
    @Override public String name(){return "Metadata pipeline hold and release "+head;}
    @Override public Set<CapabilityRequirement> requires(){return Set.of(ObservationCapabilities.REQUEST_OBSERVED,ObservationCapabilities.TOPICS,ObservationCapabilities.REQUEST_CONNECTION,ObservationCapabilities.FAULT_APPLIED,ObservationCapabilities.REQUEST_HOLD_RESOLVED,ObservationCapabilities.RESPONSE_WRITTEN).stream().map(CapabilityRequirement::new).collect(java.util.stream.Collectors.toUnmodifiableSet());}
    private static boolean named(ScenarioEvent.RequestObserved r,String topic){return r.api().value()==3 && r.version()==12 && !r.responseAttributionUnknown() && r.connection().isPresent() && r.details().topics().filter(t->!t.allTopics()).flatMap(RequestTopics::completeTargets).filter(t->t.equals(List.of(RequestTopics.Target.of(topic)))).isPresent();}
    @Override public AssertionResult evaluate(List<ScenarioEvent> trace){
        var faults=trace.stream().filter(ScenarioEvent.FaultApplied.class::isInstance).map(ScenarioEvent.FaultApplied.class::cast).filter(a->a.ruleId().equals(rule)).toList();
        if(faults.size()!=1 || faults.get(0).phase()!=RequestPhase.BEFORE_APPLY || !faults.get(0).actionKind().equals("hold-request"))return fail("missing single before-apply hold");var f=faults.get(0);
        var requests=trace.stream().filter(ScenarioEvent.RequestObserved.class::isInstance).map(ScenarioEvent.RequestObserved.class::cast).toList();
        var held=requests.stream().filter(r->r.requestId().equals(f.requestId())).toList();if(held.size()!=1 || !named(held.get(0),head) || held.get(0).sequence()>=f.sequence())return fail("wrong held request");var h=held.get(0);
        var resolved=trace.stream().filter(ScenarioEvent.RequestHoldResolved.class::isInstance).map(ScenarioEvent.RequestHoldResolved.class::cast).filter(r->r.ruleId().equals(rule)).toList();
        if(resolved.size()!=1)return fail("missing single hold resolution");var release=resolved.get(0);
        if(release.state()!=HoldState.RELEASED || release.cause()!=HoldCause.RELEASE_REQUESTED || !release.requestId().equals(h.requestId()) || !h.connection().equals(Optional.of(release.connection())) || release.sequence()<=f.sequence() || !release.causedBy().equals(Optional.of(f.eventId())))return fail("wrong hold resolution");
        var responses=trace.stream().filter(ScenarioEvent.ResponseWritten.class::isInstance).map(ScenarioEvent.ResponseWritten.class::cast).toList();
        var answers=responses.stream().filter(r->r.requestId().equals(h.requestId())).toList();if(answers.size()!=1 || answers.get(0).sequence()<=release.sequence())return fail("held request not answered after release");
        if(bystander.isPresent() && requests.stream().noneMatch(r->named(r,bystander.orElseThrow()) && !r.connection().equals(h.connection()) && r.sequence()>f.sequence() && r.sequence()<release.sequence() && responses.stream().anyMatch(w->w.requestId().equals(r.requestId()) && w.sequence()>r.sequence() && w.sequence()<release.sequence())))return fail("no independent bystander response while held");
        return AssertionResult.pass(name());
    }
    private AssertionResult fail(String why){return AssertionResult.fail(name(),why);}
}
