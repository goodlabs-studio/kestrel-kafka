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
/** A forgotten-count observation in the same established session, in an isolated reader workload.
 * Count is not the identity of a forgotten partition; native pause and exact polls separately establish delivery. */
public record FetchForgottenOracle(TopicPartition partition,int broker,String before,String after,int minimumForgotten) implements EvidenceAssertion {
    public FetchForgottenOracle {Objects.requireNonNull(partition);if(broker<0 || before.isBlank() || after.isBlank() || before.equals(after) || minimumForgotten<1 || minimumForgotten>256)throw new IllegalArgumentException("invalid forgotten Fetch window");}
    @Override public String name(){return "incremental Fetch forgets in same session "+partition;}
    @Override public List<WitnessRequirement> witnesses(){return List.of(before,after).stream().map(n->new WitnessRequirement(n,"topology",ConsistencyGuarantee.AT_LEAST_FRONTIER)).toList();}
    @Override public Set<CapabilityRequirement> requires(){var c=new HashSet<>(EvidenceAssertion.super.requires());for(var id:List.of(ObservationCapabilities.REQUEST_OBSERVED,ObservationCapabilities.FETCH_SESSION,ObservationCapabilities.REQUEST_CONNECTION))c.add(new CapabilityRequirement(id));return Set.copyOf(c);}
    @Override public AssertionResult evaluate(Evidence e){
        var lo=FetchContinuityEvidence.boundary(e,before,partition,broker);var hi=FetchContinuityEvidence.boundary(e,after,partition,broker);FetchContinuityEvidence.order(e,lo,hi);
        if(!lo.topic().topicId().equals(hi.topic().topicId()) || !lo.topic().partitions().equals(hi.topic().partitions()))return fail("topic incarnation changed");
        var requests=FetchContinuityEvidence.fetches(e,hi.frontier());
        for(var r:requests)if(r.sequence()<=hi.frontier() && r.broker()!=broker)return fail("unexpected Fetch broker before pause completes");
        for(var r:requests)if(r.sequence()>lo.frontier() && r.sequence()<=hi.frontier() && r.fetchSession().orElseThrow().forgottenPartitions()>=minimumForgotten){
            if(requests.stream().anyMatch(p->p.sequence()<=lo.frontier() && FetchContinuityEvidence.sameSession(p,r)))return AssertionResult.pass(name());
        }
        return fail("no attributable incremental forget on established session in window");
    }
    private AssertionResult fail(String why){return AssertionResult.fail(name(),why);}
}
