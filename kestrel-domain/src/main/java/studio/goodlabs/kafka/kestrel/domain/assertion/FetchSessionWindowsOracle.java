// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package studio.goodlabs.kafka.kestrel.domain.assertion;

import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.capability.*;
import studio.goodlabs.kafka.kestrel.domain.event.*;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.state.*;

/** Isolated Fetch observation windows bounded by topology witnesses. Each window must establish
 * fresh then incremental Fetch on the requested minimum number of distinct connections not
 * seen in an earlier window. Opaque backend connection IDs are evidence, not application actor IDs. */
public record FetchSessionWindowsOracle(TopicPartition partition,int broker,List<Window> windows) implements EvidenceAssertion {
    public record Window(String start,String end,int minimumConnections) {
        public Window {
            Objects.requireNonNull(start);Objects.requireNonNull(end);
            if(start.isBlank() || end.isBlank() || start.equals(end) || minimumConnections<1)throw new IllegalArgumentException("invalid Fetch lifetime window");
        }
    }
    public FetchSessionWindowsOracle {
        Objects.requireNonNull(partition);windows=List.copyOf(windows);
        if(broker<0 || windows.isEmpty() || windows.stream().flatMap(w->java.util.stream.Stream.of(w.start(),w.end())).distinct().count()!=2L*windows.size())
            throw new IllegalArgumentException("invalid Fetch lifetimes");
    }
    @Override public String name(){return "independent Fetch lifetimes for "+partition+" on "+broker;}
    @Override public List<WitnessRequirement> witnesses(){return windows.stream().flatMap(w->java.util.stream.Stream.of(w.start(),w.end())).map(n->new WitnessRequirement(n,"topology",ConsistencyGuarantee.AT_LEAST_FRONTIER)).toList();}
    @Override public Set<CapabilityRequirement> requires(){
        var result=new HashSet<>(EvidenceAssertion.super.requires());
        for(var id:List.of(ObservationCapabilities.REQUEST_OBSERVED,ObservationCapabilities.FETCH_SESSION,ObservationCapabilities.REQUEST_CONNECTION))result.add(new CapabilityRequirement(id));
        return Set.copyOf(result);
    }
    private record Boundary(long frontier,String topicId) {}
    private Boundary boundary(Evidence e,String name){
        var s=e.witness(name);
        if(!(s.query() instanceof StateQuery.Topology q) || !q.topics().contains(partition.topic()) || !(s.answer() instanceof StateAnswer.Present p)
                || !(p.value() instanceof StateValue.TopologyValue t) || !s.guarantee().satisfies(ConsistencyGuarantee.AT_LEAST_FRONTIER))
            throw new AssertionEvidenceException("missing ordered topology: "+name);
        var topics=t.topics().stream().filter(x->x.exists() && x.topic().equals(partition.topic())).toList();
        if(topics.size()!=1 || !t.brokers().contains(broker) || topics.get(0).partitions().stream().filter(x->x.partition()==partition.partition() && x.leader()==broker).count()!=1)
            throw new AssertionEvidenceException("missing expected partition leader: "+name);
        return new Boundary(s.frontier().orElseThrow(()->new AssertionEvidenceException("missing topology frontier")),topics.get(0).topicId());
    }
    @Override public AssertionResult evaluate(Evidence e){
        var target=new PartitionReference(new TopicReference.Resolved(partition.topic()),partition.partition());
        var requests=e.trace().stream().filter(ScenarioEvent.RequestObserved.class::isInstance).map(ScenarioEvent.RequestObserved.class::cast).filter(r->r.api().value()==1).toList();
        var seen=new HashSet<ConnectionId>();var requestIds=new HashSet<RequestId>();
        for(var r:requests)if(!requestIds.add(r.requestId()))return fail("duplicate Fetch identity");
        long previous=0;String incarnation=null;
        for(var w:windows){
            var from=boundary(e,w.start());var to=boundary(e,w.end());
            if(from.frontier()<previous || from.frontier()>=to.frontier() || to.frontier()>e.trace().size())throw new AssertionEvidenceException("invalid Fetch lifetime frontiers");
            if(incarnation==null)incarnation=from.topicId();
            if(!incarnation.equals(from.topicId()) || !incarnation.equals(to.topicId()))return fail("topic incarnation changed");
            // Include the gap since the previous window in the old-connection exclusion set. A delayed
            // old request cannot become a new-reader observation just by crossing a frontier.
            for(var r:requests)if(r.sequence()>previous && r.sequence()<=from.frontier()){
                if(r.connection().isEmpty() || r.responseAttributionUnknown())return fail("unknown Fetch connection before lifetime");
                seen.add(r.connection().orElseThrow());
            }
            var fresh=new HashSet<ConnectionId>();var current=new HashSet<ConnectionId>();var established=new HashSet<ConnectionId>();
            for(var r:requests)if(r.sequence()>from.frontier() && r.sequence()<=to.frontier()){
                if(r.broker()!=broker || r.version()<7 || r.fetchSession().isEmpty() || r.connection().isEmpty() || r.responseAttributionUnknown() || r.partitionsTruncated() || r.partitions().stream().anyMatch(p->!p.equals(target)))return fail("unattributable Fetch in "+w.start());
                var conn=r.connection().orElseThrow();
                if(seen.contains(conn))continue;
                boolean first=current.add(conn);
                if(first && FetchSessionEvidence.initial(r) && r.partitions().contains(target))fresh.add(conn);
                if(FetchSessionEvidence.incremental(r) && fresh.contains(conn))established.add(conn);
            }
            if(established.size()<w.minimumConnections())return fail("only "+established.size()+" independent fresh then incremental connections in "+w.start()+", expected at least "+w.minimumConnections());
            seen.addAll(current);previous=to.frontier();
        }
        return AssertionResult.pass(name());
    }
    private AssertionResult fail(String message){return AssertionResult.fail(name(),message);}
}
