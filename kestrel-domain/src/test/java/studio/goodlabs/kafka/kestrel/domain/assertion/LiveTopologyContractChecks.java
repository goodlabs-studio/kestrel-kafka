// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package studio.goodlabs.kafka.kestrel.domain.assertion;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import java.time.Instant;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.event.*;
import studio.goodlabs.kafka.kestrel.domain.kafka.*;
import studio.goodlabs.kafka.kestrel.domain.state.*;
import studio.goodlabs.kafka.kestrel.domain.scenario.*;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;
public final class LiveTopologyContractChecks {
    private static int count;
    private static final TopicPartition P=new TopicPartition("t",0);
    private static final PartitionReference REF=new PartitionReference(new TopicReference.Resolved("t"),0);
    private static void check(boolean ok){if(!ok)throw new AssertionError("contract check "+(count+1));count++;}
    private static void invalid(Runnable r){try{r.run();}catch(IllegalArgumentException | AssertionEvidenceException e){count++;return;}throw new AssertionError("invalid premise passed");}
    private static ScenarioEvent.RequestObserved req(int n,int api,int broker,String conn,int epoch,boolean cut){return new ScenarioEvent.RequestObserved(new EventId("e"+n),n,Instant.EPOCH,new RequestId("r"+n),KafkaApiKey.of(api),(short)12,broker,List.of(REF),cut,Optional.empty(),api==1?Optional.of(new FetchSession(epoch==0?0:7,epoch,0)):Optional.empty(),Optional.empty(),OptionalInt.empty(),conn==null,Optional.ofNullable(conn).map(ConnectionId::new),api==0?OptionalInt.of(-1):OptionalInt.empty(),RequestDetails.NONE,Optional.empty());}
    private static ScenarioEvent.ResponseWritten response(int n,int cause,int error){return new ScenarioEvent.ResponseWritten(new EventId("e"+n),n,Instant.EPOCH,new RequestId("r"+cause),Optional.empty(),Optional.of(new ResponseErrors(Optional.empty(),List.of(new ResponseErrors.EntityError(new ResponseErrors.Entity.Partition(REF),KafkaErrorCode.of(error))),false)),Optional.of(new EventId("e"+cause)));}
    private static StateSnapshot topology(long seq,List<Integer> brokers,int leader,String topicId){return new StateSnapshot(StateQuery.Topology.ofTopics("t"),new StateAnswer.Present(new StateValue.TopologyValue(brokers,List.of(new StateValue.TopicTopology("t",true,topicId,1,List.of(new StateValue.PartitionLeader(0,leader,OptionalInt.empty())))),List.of())),OptionalLong.of(seq),ConsistencyGuarantee.AT_LEAST_FRONTIER,"fixture");}
    private record Fixture(BrokerLifecycleOracle oracle,List<ScenarioEvent> trace,Map<String,StateSnapshot> witnesses){Evidence evidence(){return new Evidence(trace,witnesses,Optional.empty());}}
    private static Fixture fixture(BrokerLifecycleOracle.Kind kind){
        boolean replace=kind==BrokerLifecycleOracle.Kind.REPLACE,retire=kind==BrokerLifecycleOracle.Kind.RETIRE;int changed=replace?1:2,old=replace?1:retire?2:0,next=retire?0:changed;
        List<Integer> base=retire?List.of(0,1,2):List.of(0,1),absent=replace?List.of(0):List.of(0,1),after=replace?base:retire?absent:List.of(0,1,2);
        var t=new ArrayList<ScenarioEvent>();t.add(req(1,0,old,"produce-old",0,false));t.add(response(2,1,0));t.add(req(3,1,old,"fetch-old",1,false));t.add(response(4,3,0));int n=4;
        if(kind!=BrokerLifecycleOracle.Kind.ADD){n++;t.add(new ScenarioEvent.ConnectionClosed(new EventId("e"+n),n,Instant.EPOCH,ConnectionCloseReason.BROKER_REMOVED,Optional.empty(),Optional.of(new ConnectionId("fetch-old")),Optional.empty()));}
        int middle=n;t.add(req(++n,0,next,"produce-new",0,false));t.add(response(++n,n-1,0));t.add(req(++n,1,next,"fetch-new",0,false));t.add(response(++n,n-1,0));int recovered=n;t.add(req(++n,0,next,"produce-new",0,false));t.add(response(++n,n-1,0));
        var w=new HashMap<String,StateSnapshot>();w.put("before",topology(4,base,old,"same"));w.put("absent",topology(middle,absent,0,"same"));w.put("ready",topology(middle,after,next,"same"));w.put("recovered",topology(recovered,after,next,"same"));w.put("terminal",topology(n,after,next,"same"));
        return new Fixture(new BrokerLifecycleOracle(P,changed,old,retire?-1:next,kind,"before","absent","ready","recovered","terminal"),t,w);
    }
    private static StateSnapshot log(int p,List<StateValue.LogRecord> records,boolean complete){return new StateSnapshot(new StateQuery.LogRead(new TopicPartition("t",p),10,ReadIsolation.READ_UNCOMMITTED),new StateAnswer.Present(new StateValue.LogValue(0,records.size(),records,complete)),OptionalLong.empty(),ConsistencyGuarantee.UNORDERED,"fixture");}
    public static void run(){count=0;
        for(var kind:BrokerLifecycleOracle.Kind.values())check(fixture(kind).oracle.evaluate(fixture(kind).evidence()).passed());
        var f=fixture(BrokerLifecycleOracle.Kind.REPLACE);f.trace.set(4,new ScenarioEvent.ConnectionClosed(new EventId("e5"),5,Instant.EPOCH,ConnectionCloseReason.BROKER_REMOVED,Optional.empty(),Optional.of(new ConnectionId("unrelated")),Optional.empty()));check(!f.oracle.evaluate(f.evidence()).passed());
        var r=fixture(BrokerLifecycleOracle.Kind.REPLACE);r.trace.set(7,req(8,1,1,"fetch-old",0,false));check(!r.oracle.evaluate(r.evidence()).passed());
        var q=fixture(BrokerLifecycleOracle.Kind.REPLACE);q.trace.set(7,req(8,1,1,"fetch-new",1,false));check(!q.oracle.evaluate(q.evidence()).passed());
        var a=fixture(BrokerLifecycleOracle.Kind.ADD);a.witnesses.put("ready",topology(4,List.of(0,1,2),2,"different"));check(!a.oracle.evaluate(a.evidence()).passed());
        var b=fixture(BrokerLifecycleOracle.Kind.ADD);b.witnesses.put("absent",topology(4,List.of(0,1,2),0,"same"));check(!b.oracle.evaluate(b.evidence()).passed());
        var c=fixture(BrokerLifecycleOracle.Kind.RETIRE);c.trace.set(9,req(10,0,2,"wrong",0,false));check(!c.oracle.evaluate(c.evidence()).passed());
        var d=fixture(BrokerLifecycleOracle.Kind.ADD);d.trace.set(4,req(5,0,2,"new",0,true));invalid(()->d.oracle.evaluate(d.evidence()));
        var e=fixture(BrokerLifecycleOracle.Kind.ADD);e.trace.set(5,response(6,5,6));check(!e.oracle.evaluate(e.evidence()).passed());
        var g=fixture(BrokerLifecycleOracle.Kind.ADD);g.witnesses.remove("ready");invalid(()->g.oracle.evaluate(g.evidence()));
        var report=new KeyedBatchReport(List.of(new KeyedBatchReport.Receipt("writer",ActionId.generated(2),"t",List.of(new KeyedBatchReport.Record(0,0,"key-a","a"),new KeyedBatchReport.Record(1,0,"key-b","b")))));
        var oracle=new KeyedLogOracle("writer",List.of(ActionRef.generated(2)),"t",List.of("p0","p1"));
        var logs=new HashMap<String,StateSnapshot>();logs.put("p0",log(0,List.of(new StateValue.LogRecord(0,"key-a".getBytes(),"a".getBytes())),true));logs.put("p1",log(1,List.of(new StateValue.LogRecord(0,"key-b".getBytes(),"b".getBytes())),true));
        check(oracle.evaluate(new Evidence(List.of(),logs,Optional.of(report))).passed());invalid(()->oracle.evaluate(new Evidence(List.of(),logs,Optional.empty())));
        logs.put("p1",log(1,List.of(new StateValue.LogRecord(0,"wrong".getBytes(),"b".getBytes())),true));check(!oracle.evaluate(new Evidence(List.of(),logs,Optional.of(report))).passed());logs.put("p1",log(1,List.of(new StateValue.LogRecord(0,"key-b".getBytes(),"b".getBytes())),false));invalid(()->oracle.evaluate(new Evidence(List.of(),logs,Optional.of(report))));
        var batch=new ProduceKeyed("writer",List.of(new KeyedRecord("k","v")),1,2,List.of(1),1000);
        invalid(()->new ProduceKeyed("writer",batch.records(),1,2,List.of(2),1000));invalid(()->new ProduceKeyed("writer",batch.records(),2,2,List.of(1),1000));invalid(()->new OpenKeyedProducer("writer",2000,1000));
        invalid(()->new PlanBuilder().operations(List.of(new Open("writer"),batch,new Close("writer"))).build("t",List.of(Actor.producer("writer",1))));
        invalid(()->new PlanBuilder().operations(List.of(new OpenKeyedProducer("writer",200,2000),new OpenGroupConsumer("reader",ResetPolicy.EARLIEST),new PollProduced("reader","writer",ActionRef.generated(4),1000),batch,new Close("reader"),new Close("writer"))).build("t",List.of(Actor.producer("writer",1),Actor.manualGroupConsumer("reader","g"))));
        var keyed=new PlanBuilder().operations(List.of(new OpenKeyedProducer("writer",200,2000),batch,new Close("writer"))).build("t",List.of(Actor.producer("writer",1)));invalid(()->keyed.validateAgainst(List.of(),1));
        System.out.println(count+" live topology contract checks passed");
    }
    public static void main(String[] args){run();}
}
