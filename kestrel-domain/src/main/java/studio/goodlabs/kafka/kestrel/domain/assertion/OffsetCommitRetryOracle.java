// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.capability.*;
import studio.goodlabs.kafka.kestrel.domain.event.*;
import studio.goodlabs.kafka.kestrel.domain.fault.*;
import studio.goodlabs.kafka.kestrel.domain.kafka.*;
import studio.goodlabs.kafka.kestrel.domain.state.*;

/** The one ambiguous OffsetCommit attempt and its later successful retry, scoped to one group and partition.
 * Committed-offset witnesses prove the values; the recorder does not record the requested offset itself.
 * The workload must stop all selected commits at the intermediate checkpoint until resumed. */
public record OffsetCommitRetryOracle(RuleId rule, String group, TopicPartition partition, String intermediate, String after)
        implements EvidenceAssertion {
    public OffsetCommitRetryOracle {
        Objects.requireNonNull(rule); Objects.requireNonNull(partition);
        if (group == null || group.isBlank() || intermediate == null || intermediate.isBlank() || after == null || after.isBlank()
                || intermediate.equals(after)) throw new IllegalArgumentException("group and distinct commit witnesses are required");
    }
    @Override public String name() { return "ambiguous OffsetCommit retry for " + group + "/" + partition; }
    @Override public List<WitnessRequirement> witnesses() {
        return List.of(new WitnessRequirement(intermediate,"committed-offsets",ConsistencyGuarantee.AT_LEAST_FRONTIER),
                new WitnessRequirement(after,"committed-offsets",ConsistencyGuarantee.AT_LEAST_FRONTIER));
    }
    @Override public Set<CapabilityRequirement> requires() {
        var required=new LinkedHashSet<>(EvidenceAssertion.super.requires());
        for(var cap:List.of(ObservationCapabilities.RULE_ARMED,ObservationCapabilities.FAULT_APPLIED,ObservationCapabilities.REQUEST_OBSERVED,
                ObservationCapabilities.GROUP_MEMBER,ObservationCapabilities.RESPONSE_WRITTEN,ObservationCapabilities.RESPONSE_ERRORS))
            required.add(new CapabilityRequirement(cap));
        return Set.copyOf(required);
    }
    private long frontier(Evidence evidence,String name) {
        var witness=evidence.witness(name);
        if(!(witness.query() instanceof StateQuery.CommittedOffsets q) || !q.group().equals(group) || !q.partitions().contains(partition)
                || !witness.guarantee().satisfies(ConsistencyGuarantee.AT_LEAST_FRONTIER) || witness.frontier().isEmpty())
            throw new AssertionEvidenceException("commit witness does not order the selected group and partition: "+name);
        return witness.frontier().getAsLong();
    }
    @Override public AssertionResult evaluate(Evidence evidence) {
        long middle=frontier(evidence,intermediate), end=frontier(evidence,after);
        if(end<=middle) throw new AssertionEvidenceException("commit retry witnesses are not ordered");
        var armed=evidence.trace().stream().filter(e->e instanceof ScenarioEvent.RuleArmed a && a.ruleId().equals(rule)).map(e->(ScenarioEvent.RuleArmed)e).toList();
        var faults=evidence.trace().stream().filter(e->e instanceof ScenarioEvent.FaultApplied a && a.ruleId().equals(rule)).map(e->(ScenarioEvent.FaultApplied)e).toList();
        if(armed.size()!=1 || faults.size()!=1) return AssertionResult.fail(name(),"expected one arming and application");
        long start=armed.get(0).sequence(); var fault=faults.get(0);
        if(fault.sequence()<=start || fault.sequence()>middle || fault.phase()!=RequestPhase.AFTER_APPLY_BEFORE_RESPONSE || !fault.actionKind().equals("return-error"))
            return AssertionResult.fail(name(),"expected the after-apply error before the intermediate witness");
        var target=new PartitionReference(new TopicReference.Resolved(partition.topic()),partition.partition());
        Map<RequestId,ScenarioEvent.RequestObserved> selected=new LinkedHashMap<>();
        for(var event:evidence.trace()) {
            if(!(event instanceof ScenarioEvent.RequestObserved r) || r.api().value()!=8 || r.sequence()<=start || r.sequence()>end) continue;
            var member=r.groupMember().orElseThrow(()->new AssertionEvidenceException("missing OffsetCommit group"));
            if(!member.groupId().equals(group)) continue;
            if(r.partitionsTruncated() || r.partitions().stream().anyMatch(p->p.topic() instanceof TopicReference.Unresolved))
                throw new AssertionEvidenceException("incomplete OffsetCommit partition identity");
            if(!r.partitions().contains(target)) continue;
            if(r.partitions().size()!=1 || r.responseAttributionUnknown() || selected.put(r.requestId(),r)!=null)
                throw new AssertionEvidenceException("ambiguous OffsetCommit attribution");
        }
        var first=selected.get(fault.requestId());
        if(first==null || first.sequence()>=fault.sequence()) return AssertionResult.fail(name(),"fault did not act on the selected commit");
        if(selected.values().stream().filter(r->r.sequence()<=middle).count()!=1)
            return AssertionResult.fail(name(),"another selected commit occurred before the ambiguous state was witnessed");
        var retries=selected.values().stream().filter(r->r.sequence()>middle).toList();
        if(retries.size()!=1) return AssertionResult.fail(name(),"expected exactly one selected retry after the checkpoint");
        if(!response(evidence,first,target,7,fault.sequence(),middle) || !response(evidence,retries.get(0),target,0,retries.get(0).sequence(),end))
            return AssertionResult.fail(name(),"expected timeout on the ambiguous attempt and success on the retry");
        return AssertionResult.pass(name());
    }
    private static boolean response(Evidence evidence,ScenarioEvent.RequestObserved request,PartitionReference target,int code,long from,long to) {
        var responses=evidence.trace().stream().filter(e->e instanceof ScenarioEvent.ResponseWritten r && r.requestId().equals(request.requestId())).map(e->(ScenarioEvent.ResponseWritten)e).toList();
        if(responses.size()!=1) return false;
        var r=responses.get(0); if(r.sequence()<=from || r.sequence()>to) return false;
        var errors=r.errors().orElseThrow(()->new AssertionEvidenceException("missing OffsetCommit response errors"));
        if(errors.entitiesTruncated() || errors.entities().size()!=1 || !errors.entities().get(0).entity().equals(new ResponseErrors.Entity.Partition(target)))
            throw new AssertionEvidenceException("incomplete OffsetCommit response partition identity");
        return errors.errorFor(target).map(e->e.value()==code).orElse(false)
                && errors.topLevel().map(e->e.value()==0).orElse(true);
    }
}
