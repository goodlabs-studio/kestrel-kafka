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
import studio.goodlabs.kafka.kestrel.domain.kafka.*;
import studio.goodlabs.kafka.kestrel.domain.kafka.GroupOffsetResult;
import studio.goodlabs.kafka.kestrel.domain.state.*;

/** One isolated exact-wire OffsetFetch v8 exchange with complete ordered per-group evidence. */
public record BatchOffsetFetchOracle(String actor,ActionRef action,TopicPartition partition,int broker,String before,String after,List<GroupOffsetResult> expected,Optional<RuleId> fault,Optional<String> previousWindow) implements EvidenceAssertion, ActionReferences {
    @Override public List<ActionRef> references(){return List.of(action);}
    public BatchOffsetFetchOracle {Objects.requireNonNull(partition);Objects.requireNonNull(fault);Objects.requireNonNull(previousWindow);expected=List.copyOf(expected);if(actor.isBlank() || broker<0 || before.isBlank() || after.isBlank() || before.equals(after) || expected.isEmpty() || expected.size()>64 || expected.stream().map(GroupOffsetResult::group).distinct().count()!=expected.size() || previousWindow.filter(n->n.isBlank() || n.equals(before)||n.equals(after)).isPresent())throw new IllegalArgumentException("invalid batch offset evidence window");}
    @Override public String name(){return "offset batch "+actor+"/"+action;}
    @Override public boolean requiresWorkload(){return true;}
    @Override public List<WitnessRequirement> witnesses(){var names=new ArrayList<>(List.of(before,after));previousWindow.ifPresent(names::add);return names.stream().map(n->new WitnessRequirement(n,"topology",ConsistencyGuarantee.AT_LEAST_FRONTIER)).toList();}
    @Override public Set<CapabilityRequirement> requires(){var out=new LinkedHashSet<>(EvidenceAssertion.super.requires());for(var c:List.of(ObservationCapabilities.REQUEST_OBSERVED,ObservationCapabilities.GROUPS,ObservationCapabilities.REQUEST_CONNECTION,ObservationCapabilities.RESPONSE_WRITTEN,ObservationCapabilities.RESPONSE_ERRORS))out.add(new CapabilityRequirement(c));if(fault.isPresent())out.add(new CapabilityRequirement(ObservationCapabilities.FAULT_APPLIED));return Set.copyOf(out);}
    private AssertionResult fail(String why){return AssertionResult.fail(name(),why);}
    @Override public AssertionResult evaluate(Evidence e){
        var receipt=e.workload(BatchOffsetFetchReport.class).receipt(actor,action);
        if(!receipt.groups().equals(expected))return fail("client batch result differs from declaration");
        var requests=CoordinatorLookupOracle.requests(e,before,after,9);
        if(requests.size()!=1)return fail("expected one unsplit OffsetFetch request");
        var request=requests.get(0);
        var names=request.details().groups().orElseThrow(()->new AssertionEvidenceException("missing batch group keys")).completeGroups().orElseThrow(()->new AssertionEvidenceException("truncated batch group keys"));
        if(request.version()!=8 || request.broker()!=broker || !names.equals(expected.stream().map(GroupOffsetResult::group).toList()))return fail("batch version, route or ordered keys differ");
        var connection=request.connection().orElseThrow(()->new AssertionEvidenceException("missing batch connection identity"));
        if(previousWindow.isPresent()){
            var previous=CoordinatorLookupOracle.requests(e,previousWindow.orElseThrow(),before,9);
            if(previous.size()!=1 || previous.get(0).broker()!=broker || previous.get(0).connection().isEmpty() || !connection.equals(previous.get(0).connection().orElseThrow()))return fail("retry did not use the retained connection");
            if(CoordinatorLookupOracle.answer(e,previous.get(0)).sequence()>=request.sequence())return fail("retry preceded the previous response");
        }
        var response=CoordinatorLookupOracle.answer(e,request);
        var errors=response.errors().orElseThrow(()->new AssertionEvidenceException("missing batch response codes"));
        var entities=errors.completeEntities().orElseThrow(()->new AssertionEvidenceException("truncated batch response"));
        var wanted=new ArrayList<ResponseErrors.EntityError>();
        for(var g:expected){
            int old=CoordinatorLookupOracle.coordinator(e,before,CoordinatorKind.GROUP,g.group()),now=CoordinatorLookupOracle.coordinator(e,after,CoordinatorKind.GROUP,g.group());
            if(old!=now || (g.error()==16?old==broker:old!=broker))return fail("group placement contradicts batch route: "+g.group());
            wanted.add(new ResponseErrors.EntityError(new ResponseErrors.Entity.Group(g.group()),KafkaErrorCode.of(g.error())));
            if(g.error()==0)wanted.add(new ResponseErrors.EntityError(new ResponseErrors.Entity.Partition(new PartitionReference(new TopicReference.Resolved(partition.topic()),partition.partition())),KafkaErrorCode.of(0),Optional.of(g.group())));
        }
        if(errors.topLevel().isPresent() || !entities.equals(wanted))return fail("backend per-group response differs");
        if(fault.isPresent()){
            var applied=e.trace().stream().filter(x->x instanceof ScenarioEvent.FaultApplied f && f.ruleId().equals(fault.orElseThrow())).map(ScenarioEvent.FaultApplied.class::cast).toList();
            if(applied.size()!=1 || !applied.get(0).requestId().equals(request.requestId()) || applied.get(0).phase()!=RequestPhase.BEFORE_APPLY || applied.get(0).sequence()<=request.sequence() || applied.get(0).sequence()>=response.sequence())return fail("missing correlated before-apply batch fault");
        }
        return AssertionResult.pass(name());
    }
}
