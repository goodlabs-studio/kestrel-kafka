// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.event.*;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.state.*;
final class FetchContinuityEvidence {
    record Boundary(long frontier,StateValue.TopicTopology topic) {}
    static Boundary boundary(Evidence e,String name,TopicPartition partition,int broker){
        var s=e.witness(name);
        if(!(s.query() instanceof StateQuery.Topology q) || !q.topics().contains(partition.topic()) || !(s.answer() instanceof StateAnswer.Present p) || !(p.value() instanceof StateValue.TopologyValue t) || !s.guarantee().satisfies(ConsistencyGuarantee.AT_LEAST_FRONTIER))throw new AssertionEvidenceException("missing ordered topology "+name);
        var topics=t.topics().stream().filter(x->x.exists() && x.topic().equals(partition.topic())).toList();
        if(topics.size()!=1 || !t.brokers().contains(broker) || topics.get(0).partitions().stream().filter(x->x.partition()==partition.partition() && x.leader()==broker).count()!=1)throw new AssertionEvidenceException("wrong leader premise at "+name);
        return new Boundary(s.frontier().orElseThrow(()->new AssertionEvidenceException("missing frontier")),topics.get(0));
    }
    static List<ScenarioEvent.RequestObserved> fetches(Evidence e,long through){
        var result=e.trace().stream().filter(ScenarioEvent.RequestObserved.class::isInstance).map(ScenarioEvent.RequestObserved.class::cast).filter(r->r.api().value()==1 && r.sequence()<=through).toList();
        var seen=new HashSet<RequestId>();
        for(var r:result)if(!seen.add(r.requestId()) || r.fetchSession().isEmpty() || r.version()<7 || r.partitionsTruncated() || r.partitions().stream().anyMatch(p->p.topic() instanceof TopicReference.Unresolved))throw new AssertionEvidenceException("incomplete or ambiguous Fetch evidence");
        return result;
    }
    static boolean sameSession(ScenarioEvent.RequestObserved earlier,ScenarioEvent.RequestObserved later){
        var a=earlier.fetchSession().orElseThrow();var b=later.fetchSession().orElseThrow();
        return earlier.broker()==later.broker() && FetchSessionEvidence.incremental(earlier) && FetchSessionEvidence.incremental(later) && a.sessionId()==b.sessionId() && a.sessionEpoch()<b.sessionEpoch() && earlier.connection().isPresent() && earlier.connection().equals(later.connection()) && !earlier.responseAttributionUnknown() && !later.responseAttributionUnknown();
    }
    static void order(Evidence e,Boundary before,Boundary after){if(before.frontier()>after.frontier() || after.frontier()>e.trace().size() || before.frontier()<0)throw new AssertionEvidenceException("invalid Fetch window frontiers");}
}
