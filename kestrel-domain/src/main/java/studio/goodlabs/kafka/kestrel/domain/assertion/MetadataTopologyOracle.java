// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.state.*;
/** Compare actual client Metadata with independent topology. */
public record MetadataTopologyOracle(String actor,ActionRef action,String topic,String witness) implements EvidenceAssertion, ActionReferences {
    @Override public List<ActionRef> references(){return List.of(action);}
    public MetadataTopologyOracle {if(actor.isBlank() || topic.isBlank() || witness.isBlank())throw new IllegalArgumentException("invalid Metadata topology assertion");}
    @Override public String name(){return "Metadata topology "+actor+"/"+action+" at "+witness;}
    @Override public boolean requiresWorkload(){return true;}
    @Override public List<WitnessRequirement> witnesses(){return List.of(new WitnessRequirement(witness,"topology",ConsistencyGuarantee.AT_LEAST_FRONTIER));}
    private StateValue.TopicTopology topic(Evidence e,String name){var s=e.witness(name);if(!(s.query() instanceof StateQuery.Topology q) || !q.topics().contains(topic) || !(s.answer() instanceof StateAnswer.Present p) || !(p.value() instanceof StateValue.TopologyValue t))throw new AssertionEvidenceException("missing topology "+name);return t.topics().stream().filter(x->x.topic().equals(topic) && x.exists()).findFirst().orElseThrow(()->new AssertionEvidenceException("missing topic "+topic));}
    @Override public AssertionResult evaluate(Evidence e){
        var claim=e.workload(MetadataTopologyReport.class).receipt(actor,action);var actual=topic(e,witness);
        if(!claim.topic().equals(topic) || !claim.topicId().equals(actual.topicId()) || claim.partitions().size()!=actual.partitions().size())return fail("topic identity or partition count differs");
        for(var p:actual.partitions()){var got=claim.partitions().stream().filter(x->x.partition()==p.partition()).findFirst();if(got.isEmpty() || got.get().leader()!=p.leader())return fail("leader differs for partition "+p.partition());}
        return AssertionResult.pass(name());
    }
    private AssertionResult fail(String why){return AssertionResult.fail(name(),why);}
}
