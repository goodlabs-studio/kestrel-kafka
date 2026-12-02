// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package studio.goodlabs.kafka.kestrel.domain.assertion;

import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.capability.*;
import studio.goodlabs.kafka.kestrel.domain.event.*;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee;

/** First-occurrence protocol order for one transaction, scoped by transactional ID and output partition.
 * The implicit protocol must never send either legacy enrolment API. A trace with missing identity or intent is invalid. */
public record TransactionProtocolOracle(String txn,TopicPartition partition,String group,String from,String to,
                                        boolean implicit,boolean initial,boolean commit,boolean offsetCommit) implements EvidenceAssertion {
    public TransactionProtocolOracle {
        Objects.requireNonNull(partition);
        if(txn.isBlank() || from.isBlank() || to.isBlank() || from.equals(to) || offsetCommit && (group.isBlank() || !commit)) throw new IllegalArgumentException("invalid transaction protocol window");
    }
    @Override public String name() { return "transaction protocol "+txn+" "+from+".."+to; }
    @Override public List<WitnessRequirement> witnesses() { return List.of(new WitnessRequirement(from,"partition-offsets",ConsistencyGuarantee.AT_LEAST_FRONTIER),new WitnessRequirement(to,"partition-offsets",ConsistencyGuarantee.AT_LEAST_FRONTIER)); }
    @Override public Set<CapabilityRequirement> requires() {
        var r=new LinkedHashSet<>(EvidenceAssertion.super.requires());
        for(var c:List.of(ObservationCapabilities.REQUEST_OBSERVED,ObservationCapabilities.PRODUCER_IDENTITY,ObservationCapabilities.COORDINATOR_KEYS,ObservationCapabilities.END_TXN_COMMIT)) r.add(new CapabilityRequirement(c));
        if(!group.isBlank()) r.add(new CapabilityRequirement(ObservationCapabilities.GROUP_MEMBER));
        return Set.copyOf(r);
    }
    @Override public AssertionResult evaluate(Evidence evidence) {
        long lo=evidence.witness(from).frontier().orElseThrow(()->new AssertionEvidenceException("missing transaction start frontier")), hi=evidence.witness(to).frontier().orElseThrow(()->new AssertionEvidenceException("missing transaction end frontier"));
        if(lo>hi || hi>evidence.trace().size()) throw new AssertionEvidenceException("invalid transaction protocol window");
        var selected=new ArrayList<ScenarioEvent.RequestObserved>();
        for(var e:evidence.trace()) if(e instanceof ScenarioEvent.RequestObserved r && r.sequence()>lo && r.sequence()<=hi && matches(r)) selected.add(r);
        var apis=selected.stream().map(r->(int)r.api().value()).toList();
        if(implicit && (apis.contains(24)||apis.contains(25))) return fail("implicit transaction used legacy enrolment: "+apis);
        var ordered=new ArrayList<Integer>(); if(initial) ordered.addAll(List.of(10,22)); if(!implicit) ordered.add(24); ordered.add(0);
        if(offsetCommit) { if(!implicit) ordered.add(25); ordered.add(28); } ordered.add(26);
        int previous=-1;
        for(int api:ordered) { int next=apis.indexOf(api); if(next<=previous) return fail("protocol first-occurrence order: "+apis+", expected "+ordered); previous=next; }
        var ends=selected.stream().filter(r->r.api().value()==26).toList();
        if(ends.size()!=1 || selected.get(selected.size()-1)!=ends.get(0)) return fail("expected exactly one final EndTxn: "+apis);
        if(ends.get(0).details().endTxnCommit().orElseThrow(()->new AssertionEvidenceException("unreported EndTxn intent"))!=commit) return fail("incorrect EndTxn intent");
        for(var r:selected) {
            int api=r.api().value();
            if(implicit && ((api==0&&r.version()<12)||(api==26&&r.version()<5)||(api==28&&r.version()<5))) return fail("legacy API version in implicit transaction: "+api+"/"+r.version());
            if(!implicit && (api==24&&r.version()>3 || api==26&&r.version()>4)) return fail("non-classic transaction API version");
        }
        return AssertionResult.pass(name());
    }
    private boolean matches(ScenarioEvent.RequestObserved r) {
        int api=r.api().value();
        if(api==10) {
            var keys=r.details().coordinatorKeys().orElseThrow(()->new AssertionEvidenceException("unreported coordinator keys"));
            if(keys.completeKeys().isEmpty() || r.version()>0 && keys.keyType().isEmpty()) throw new AssertionEvidenceException("incomplete coordinator keys");
            return keys.keyType().orElse(0)==1 && keys.completeKeys().orElseThrow().contains(txn);
        }
        if(!Set.of(0,22,24,25,26,28).contains(api)) return false;
        if(api==0) {
            if(r.partitionsTruncated() || r.partitions().stream().anyMatch(p->p.topic() instanceof TopicReference.Unresolved)) throw new AssertionEvidenceException("incomplete Produce partition attribution");
            if(!r.partitions().contains(new PartitionReference(new TopicReference.Resolved(partition.topic()),partition.partition()))) return false;
        }
        var identity=r.producer().orElseThrow(()->new AssertionEvidenceException("unreported transaction identity for API "+api));
        if(identity.transactionalId().filter(txn::equals).isEmpty()) return false;
        if(api==28 && !group.isBlank() && !r.groupMember().orElseThrow(()->new AssertionEvidenceException("unreported TxnOffsetCommit group")).groupId().equals(group)) throw new AssertionEvidenceException("transaction offset commit addressed wrong group");
        return true;
    }
    private AssertionResult fail(String why) { return AssertionResult.fail(name(),why); }
}
