// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.capability.*;
import studio.goodlabs.kafka.kestrel.domain.event.*;
import studio.goodlabs.kafka.kestrel.domain.kafka.*;
import studio.goodlabs.kafka.kestrel.domain.state.*;

/** A bounded count over a selected partition, between two independently ordered offset witnesses. */
public record PartitionRequestWindowOracle(KafkaApiKey api, TopicPartition partition, String before, String after,
                                            int minimum, int maximum) implements EvidenceAssertion {
    public PartitionRequestWindowOracle {
        Objects.requireNonNull(api); Objects.requireNonNull(partition);
        if(before.isBlank() || after.isBlank() || before.equals(after) || minimum<0 || maximum<minimum)
            throw new IllegalArgumentException("invalid partition request window");
    }
    @Override public String name() { return "API " + api.value() + " on " + partition + " count in ["+minimum+","+maximum+"]"; }
    @Override public List<WitnessRequirement> witnesses() {
        return List.of(new WitnessRequirement(before,"partition-offsets",ConsistencyGuarantee.AT_LEAST_FRONTIER),
                new WitnessRequirement(after,"partition-offsets",ConsistencyGuarantee.AT_LEAST_FRONTIER));
    }
    @Override public Set<CapabilityRequirement> requires() {
        var required=new LinkedHashSet<>(EvidenceAssertion.super.requires()); required.add(new CapabilityRequirement(ObservationCapabilities.REQUEST_OBSERVED)); return Set.copyOf(required);
    }
    @Override public AssertionResult evaluate(Evidence evidence) {
        long lo=frontier(evidence.witness(before)), hi=frontier(evidence.witness(after));
        if(lo>hi || hi>evidence.trace().size()) throw new AssertionEvidenceException("invalid request window order");
        var target=new PartitionReference(new TopicReference.Resolved(partition.topic()),partition.partition());
        int count=0;
        for(var event:evidence.trace()) if(event instanceof ScenarioEvent.RequestObserved r && r.api().equals(api) && r.sequence()>lo && r.sequence()<=hi) {
            if(r.partitionsTruncated() || r.partitions().stream().anyMatch(p->p.topic() instanceof TopicReference.Unresolved)) throw new AssertionEvidenceException("partition attribution incomplete");
            if(r.partitions().contains(target)) count++;
        }
        return count>=minimum && count<=maximum ? AssertionResult.pass(name()) : AssertionResult.fail(name(),"observed " + count);
    }
    private long frontier(StateSnapshot snapshot) {
        if(!(snapshot.query() instanceof StateQuery.PartitionOffsets p) || !p.partitions().contains(partition)) throw new AssertionEvidenceException("wrong partition witness");
        return snapshot.frontier().orElseThrow(()->new AssertionEvidenceException("missing frontier"));
    }
}
