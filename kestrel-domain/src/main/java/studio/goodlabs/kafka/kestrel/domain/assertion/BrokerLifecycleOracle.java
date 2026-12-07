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

/** Evidence for isolated live-client broker membership changes. No actor/connection identity inference. */
public record BrokerLifecycleOracle(TopicPartition partition, int changedBroker, int oldLeader, int newLeader,
        Kind kind, String before, String absent, String ready, String recovered, String terminal) implements EvidenceAssertion {
    public enum Kind { ADD, REPLACE, RETIRE }
    public BrokerLifecycleOracle {
        Objects.requireNonNull(partition); Objects.requireNonNull(kind);
        var names=List.of(before,absent,ready,recovered,terminal);
        if(changedBroker<0 || oldLeader<0 || (kind==Kind.RETIRE?newLeader!=-1:newLeader<0) || names.stream().anyMatch(String::isBlank) || new HashSet<>(names).size()!=5
                || kind==Kind.ADD && (changedBroker!=newLeader || oldLeader==newLeader)
                || kind==Kind.REPLACE && (changedBroker!=oldLeader || oldLeader!=newLeader)
                || kind==Kind.RETIRE && changedBroker!=oldLeader)
            throw new IllegalArgumentException("invalid broker lifecycle expectation");
    }
    @Override public String name(){return "live client broker "+kind+" for "+partition;}
    @Override public List<WitnessRequirement> witnesses(){return List.of(before,absent,ready,recovered,terminal).stream().map(n->new WitnessRequirement(n,"topology",ConsistencyGuarantee.AT_LEAST_FRONTIER)).toList();}
    @Override public Set<CapabilityRequirement> requires(){
        var c=new HashSet<>(EvidenceAssertion.super.requires());
        for(var id:List.of(ObservationCapabilities.REQUEST_OBSERVED,ObservationCapabilities.RESPONSE_WRITTEN,ObservationCapabilities.RESPONSE_ERRORS))c.add(new CapabilityRequirement(id));
        if(kind!=Kind.ADD)for(var id:List.of(ObservationCapabilities.REQUEST_CONNECTION,ObservationCapabilities.CONNECTION_CLOSED,ObservationCapabilities.CONNECTION_CLOSED_CONNECTION))c.add(new CapabilityRequirement(id));
        if(kind==Kind.REPLACE)c.add(new CapabilityRequirement(ObservationCapabilities.FETCH_SESSION));
        return Set.copyOf(c);
    }
    private record Boundary(long frontier,Set<Integer> brokers,String topicId,int leader){}
    private Boundary read(Evidence e,String name){
        var s=e.witness(name);
        if(!(s.query() instanceof StateQuery.Topology q) || !q.topics().contains(partition.topic()) || !(s.answer() instanceof StateAnswer.Present p)
                || !(p.value() instanceof StateValue.TopologyValue t) || !s.guarantee().satisfies(ConsistencyGuarantee.AT_LEAST_FRONTIER))throw new AssertionEvidenceException("missing ordered topology "+name);
        var topics=t.topics().stream().filter(x->x.topic().equals(partition.topic()) && x.exists()).toList();
        if(topics.size()!=1 || t.brokers().size()!=new HashSet<>(t.brokers()).size())throw new AssertionEvidenceException("ambiguous topology "+name);
        var leaders=topics.get(0).partitions().stream().filter(x->x.partition()==partition.partition()).toList();
        if(leaders.size()!=1 || !t.brokers().contains(leaders.get(0).leader()))throw new AssertionEvidenceException("missing live partition leader "+name);
        return new Boundary(s.frontier().orElseThrow(()->new AssertionEvidenceException("missing frontier")),Set.copyOf(t.brokers()),topics.get(0).topicId(),leaders.get(0).leader());
    }
    @Override public AssertionResult evaluate(Evidence e){
        var b=read(e,before);var a=read(e,absent);var r=read(e,ready);var f=read(e,recovered);var t=read(e,terminal);
        var boundaries=List.of(b,a,r,f,t);long last=0;
        for(var x:boundaries){if(x.frontier()<last || x.frontier()>e.trace().size())throw new AssertionEvidenceException("invalid lifecycle frontier");last=x.frontier();if(!x.topicId().equals(b.topicId()))return fail("topic incarnation changed");}
        int successor=kind==Kind.RETIRE?r.leader():newLeader;
        if(b.leader()!=oldLeader || r.leader()!=successor || f.leader()!=successor || t.leader()!=successor || a.brokers().contains(changedBroker))return fail("incorrect broker lifecycle premise");
        var without=new HashSet<>(b.brokers());without.remove(changedBroker);
        var finalBrokers=new HashSet<>(without);if(kind!=Kind.RETIRE)finalBrokers.add(changedBroker);
        if((kind!=Kind.ADD)!=b.brokers().contains(changedBroker) || !a.brokers().equals(without) || !r.brokers().equals(finalBrokers) || !f.brokers().equals(finalBrokers) || !t.brokers().equals(finalBrokers))return fail("wrong broker membership transition");
        if(r.frontier()>=f.frontier() || f.frontier()>=t.frontier())return fail("missing recovered workload or terminal window");
        var target=new PartitionReference(new TopicReference.Resolved(partition.topic()),partition.partition());
        var requests=new LinkedHashMap<RequestId,ScenarioEvent.RequestObserved>();
        for(var event:e.trace())if(event instanceof ScenarioEvent.RequestObserved req && (req.api().value()==0 || req.api().value()==1) && req.sequence()<=t.frontier()){
            if(req.partitionsTruncated() || req.partitions().stream().anyMatch(p->p.topic() instanceof TopicReference.Unresolved) || requests.put(req.requestId(),req)!=null)throw new AssertionEvidenceException("incomplete or duplicate data request");
            if(kind==Kind.RETIRE && req.sequence()>f.frontier() && req.broker()==changedBroker)return fail("data request on retired broker after recovery");
        }
        if(!success(e,requests,target,oldLeader,0,b.frontier(),0) || !success(e,requests,target,successor,r.frontier(),f.frontier(),0)
                || !success(e,requests,target,successor,a.frontier(),f.frontier(),1) || !success(e,requests,target,successor,f.frontier(),t.frontier(),0))return fail("missing attributable successful data traffic across transition");
        if(kind!=Kind.ADD){
            var oldConnections=new HashSet<ConnectionId>();
            for(var req:requests.values())if(req.broker()==changedBroker && req.sequence()<=b.frontier() && req.connection().isPresent())oldConnections.add(req.connection().orElseThrow());
            var removed=new HashSet<ConnectionId>();
            for(var ev:e.trace())if(ev instanceof ScenarioEvent.ConnectionClosed c && c.reason()==ConnectionCloseReason.BROKER_REMOVED && c.sequence()>b.frontier() && c.sequence()<=f.frontier())c.connection().filter(oldConnections::contains).ifPresent(removed::add);
            if(removed.isEmpty())return fail("no independently attributed removed connection");
            if(kind==Kind.REPLACE){
                if(requests.values().stream().noneMatch(q->q.broker()==changedBroker && q.sequence()<=b.frontier() && FetchSessionEvidence.incremental(q) && q.connection().filter(removed::contains).isPresent()))return fail("no established session on removed connection");
                var first=requests.values().stream().filter(q->q.api().value()==1 && q.broker()==changedBroker && q.sequence()>a.frontier()).findFirst();
                if(first.isEmpty() || !FetchSessionEvidence.fullFetch(first.get()) || first.get().responseAttributionUnknown() || first.get().connection().isEmpty() || oldConnections.contains(first.get().connection().orElseThrow()) || !first.get().partitions().contains(target))return fail("first replacement Fetch did not open a new session on a new connection");
            }
        }
        return AssertionResult.pass(name());
    }
    private boolean success(Evidence e,Map<RequestId,ScenarioEvent.RequestObserved> requests,PartitionReference target,int broker,long lo,long hi,int api){
        var answered=new HashSet<RequestId>();boolean found=false;
        for(var event:e.trace())if(event instanceof ScenarioEvent.ResponseWritten resp && resp.sequence()<=hi){
            var req=requests.get(resp.requestId());
            if(req==null || req.api().value()!=api || req.broker()!=broker || req.sequence()<=lo || !req.partitions().contains(target))continue;
            if(req.responseAttributionUnknown() || resp.sequence()<=req.sequence() || !answered.add(req.requestId()))throw new AssertionEvidenceException("ambiguous data response");
            var errors=resp.errors().flatMap(ResponseErrors::completeEntities).orElseThrow(()->new AssertionEvidenceException("missing complete data response"));
            var selected=errors.stream().filter(x->x.group().isEmpty() && x.entity().equals(new ResponseErrors.Entity.Partition(target))).toList();
            if(selected.size()>1)throw new AssertionEvidenceException("duplicate partition response");
            if(selected.size()==1 && selected.get(0).error().value()==0 && resp.errors().orElseThrow().topLevel().map(x->x.value()==0).orElse(true))found=true;
        }
        return found;
    }
    private AssertionResult fail(String why){return AssertionResult.fail(name(),why);}
}
