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
/** Require a unique actual patch application and subsequent attributable response in the selected window. */
public record AppliedResponseOracle(RuleId rule,KafkaApiKey api,TopicPartition partition,String before,String after,int broker,OptionalInt version) implements EvidenceAssertion {
    public AppliedResponseOracle{Objects.requireNonNull(rule);Objects.requireNonNull(api);Objects.requireNonNull(partition);Objects.requireNonNull(version);if(before.isBlank() || after.isBlank() || before.equals(after) || broker<0 || version.orElse(0)<0 || version.orElse(0)>Short.MAX_VALUE)throw new IllegalArgumentException("invalid applied response assertion");}
    @Override public String name(){return "attributable patched response "+rule.value();}
    @Override public List<WitnessRequirement> witnesses(){return List.of(before,after).stream().map(n->new WitnessRequirement(n,"partition-offsets",ConsistencyGuarantee.AT_LEAST_FRONTIER)).toList();}
    @Override public Set<CapabilityRequirement> requires(){var c=new HashSet<>(EvidenceAssertion.super.requires());for(var id:List.of(ObservationCapabilities.REQUEST_OBSERVED,ObservationCapabilities.FAULT_APPLIED,ObservationCapabilities.RESPONSE_WRITTEN))c.add(new CapabilityRequirement(id));return Set.copyOf(c);}
    private long frontier(Evidence e,String n){var s=e.witness(n);if(!(s.query() instanceof StateQuery.PartitionOffsets p) || !p.partitions().contains(partition))throw new AssertionEvidenceException("wrong applied-response witness");return s.frontier().orElseThrow(()->new AssertionEvidenceException("missing applied-response frontier"));}
    @Override public AssertionResult evaluate(Evidence e){long lo=frontier(e,before),hi=frontier(e,after);if(lo>hi || hi>e.trace().size())throw new AssertionEvidenceException("invalid applied-response window");var faults=e.trace().stream().filter(ScenarioEvent.FaultApplied.class::isInstance).map(ScenarioEvent.FaultApplied.class::cast).filter(f->f.ruleId().equals(rule)).toList();if(faults.size()!=1)return fail("expected exactly one fault application");var f=faults.get(0);
        var requests=e.trace().stream().filter(ScenarioEvent.RequestObserved.class::isInstance).map(ScenarioEvent.RequestObserved.class::cast).filter(r->r.requestId().equals(f.requestId())).toList();if(requests.size()!=1 || requests.get(0).responseAttributionUnknown())throw new AssertionEvidenceException("missing or ambiguous patched request");var r=requests.get(0);
        if(!r.api().equals(api) || r.broker()!=broker || version.isPresent() && r.version()!=version.getAsInt() || r.sequence()<=lo || r.sequence()>=f.sequence() || f.sequence()>hi || f.phase()!=RequestPhase.BEFORE_SEND || !f.actionKind().equals("patch-response"))return fail("patch applied to wrong request, phase or window");
        if(api.value()!=3){var target=new PartitionReference(new TopicReference.Resolved(partition.topic()),partition.partition());if(r.partitionsTruncated() || !r.partitions().equals(List.of(target)))return fail("wrong or incomplete selected partition");}
        var replies=e.trace().stream().filter(ScenarioEvent.ResponseWritten.class::isInstance).map(ScenarioEvent.ResponseWritten.class::cast).filter(x->x.requestId().equals(r.requestId())).toList();return replies.size()==1 && replies.get(0).sequence()>f.sequence() && replies.get(0).sequence()<=hi?AssertionResult.pass(name()):fail("patched answer was not written within the window");
    }
    private AssertionResult fail(String why){return AssertionResult.fail(name(),why);}
}
