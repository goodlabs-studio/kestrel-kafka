// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package studio.goodlabs.kafka.kestrel.domain.assertion;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import java.time.*;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.event.*;
import studio.goodlabs.kafka.kestrel.domain.fault.*;
import studio.goodlabs.kafka.kestrel.domain.kafka.*;
import studio.goodlabs.kafka.kestrel.domain.state.*;
import studio.goodlabs.kafka.kestrel.domain.scenario.*;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;
public final class OverlappingInitChecks {
    static final TopicPartition P=new TopicPartition("t",0);
    static final PartitionReference TARGET=new PartitionReference(new TopicReference.Resolved("t"),0);
    static final RuleId RULE=new RuleId("hold");static final HoldId HOLD=new HoldId("held");
    static final Optional<ConnectionId> OLD=connection("old"),NEW=connection("new"),OLD_DATA=connection("old-data"),NEW_DATA=connection("new-data");
    static int count;
    static Optional<ConnectionId> connection(String value){return Optional.of(new ConnectionId(value));}
    static EventId id(int n){return new EventId("event"+n);}static Optional<EventId> cause(int n){return Optional.of(id(n));}static RequestId req(String n){return new RequestId(n);}
    static void check(boolean yes){count++;if(!yes)throw new AssertionError("check "+count);}
    static void reject(Runnable r){count++;try{r.run();throw new AssertionError("expected rejection "+count);}catch(IllegalArgumentException|AssertionEvidenceException expected){}}
    static ScenarioEvent.RequestObserved request(int seq,String name,int api,int epoch,int base,Optional<ConnectionId> conn){
        return new ScenarioEvent.RequestObserved(id(seq),seq,Instant.EPOCH,req(name),KafkaApiKey.of(api),(short)(api==0?7:3),api==0?1:0,
                api==0||api==24?List.of(TARGET):List.of(),false,Optional.of(new ProducerIdentity(api==22?-1:9,(short)epoch,Optional.of("txn"),api==0?List.of(new ProducerIdentity.ProducedBatch(TARGET,base)):List.of(),false)),Optional.empty(),Optional.empty(),OptionalInt.empty(),false,conn,api==0?OptionalInt.of(-1):OptionalInt.empty(),api==26?RequestDetails.ofEndTxn(true):RequestDetails.NONE,Optional.empty());
    }
    static ScenarioEvent.ResponseWritten response(int seq,String name,int api,int code,int request,Optional<ConnectionId> conn){return new ScenarioEvent.ResponseWritten(id(seq),seq,Instant.EPOCH,req(name),Optional.empty(),Optional.of(new ResponseErrors(api==22||api==26?Optional.of(KafkaErrorCode.of(code)):Optional.empty(),api==22||api==26?List.of():List.of(new ResponseErrors.EntityError(new ResponseErrors.Entity.Partition(TARGET),KafkaErrorCode.of(code))),false)),OptionalInt.empty(),conn,cause(request));}
    static void tx(List<ScenarioEvent> trace,String prefix,int epoch,int base,Optional<ConnectionId> coordinator,Optional<ConnectionId> data,List<Integer> codes){for(int i=0;i<3;i++){int seq=trace.size()+1;int api=List.of(24,0,26).get(i);String n=prefix+api;var c=api==0?data:coordinator;trace.add(request(seq,n,api,epoch,base,c));trace.add(response(seq+1,n,api,codes.get(i),seq,c));}}
    static List<ScenarioEvent> trace(boolean refused){var t=new ArrayList<ScenarioEvent>();t.add(request(1,"old",22,-1,0,OLD));t.add(new ScenarioEvent.FaultApplied(id(2),2,Instant.EPOCH,RULE,req("old"),RequestPhase.BEFORE_SEND,"withhold-response",cause(1)));t.add(new ScenarioEvent.ResponseWithheld(id(3),3,Instant.EPOCH,HOLD,RULE,req("old"),cause(2)));t.add(request(4,"new",22,-1,0,NEW));t.add(response(5,"new",22,0,4,NEW));tx(t,"first",1,0,NEW,NEW_DATA,List.of(0,0,0));t.add(new ScenarioEvent.ResponseReleased(id(12),12,Instant.EPOCH,HOLD,req("old"),HoldState.RELEASED,HoldCause.RELEASE_REQUESTED,cause(3)));t.add(response(13,"old",22,0,2,OLD));if(!refused)tx(t,"stale",0,0,OLD,OLD_DATA,List.of(47,47,47));tx(t,"final",1,1,NEW,NEW_DATA,List.of(0,0,0));return t;}
    static StateSnapshot frontier(long at){return new StateSnapshot(new StateQuery.PartitionOffsets(Set.of(P)),new StateAnswer.Present(new StateValue.PartitionOffsetsValue(Map.of(P,new StateValue.PartitionOffset(0,0,OptionalLong.of(0))))),OptionalLong.of(at),ConsistencyGuarantee.AT_LEAST_FRONTIER,"test");}
    static StateSnapshot state(int epoch){return new StateSnapshot(new StateQuery.TransactionState("txn"),new StateAnswer.Present(new StateValue.TransactionStateValue("txn",true,"Empty",9,epoch,60000,OptionalLong.empty(),List.of())),OptionalLong.empty(),ConsistencyGuarantee.UNORDERED,"test");}
    static Map<String,StateSnapshot> witnesses(boolean refused){return Map.of("held",frontier(3),"init",frontier(5),"commit",frontier(11),"late",frontier(13),"probe",frontier(refused?13:19),"end",frontier(refused?19:25),"old-state",state(0),"new-state",state(1));}
    static OverlappingInitReport.Init receipt(String actor,int ordinal,int start,int code,int epoch){return new OverlappingInitReport.Init(actor,ActionId.generated(ordinal),ActionId.generated(start),code,code==0?OptionalLong.of(9):OptionalLong.empty(),code==0?OptionalInt.of(epoch):OptionalInt.empty());}
    static OverlappingInitReport report(boolean refused){return new OverlappingInitReport(List.of(receipt("old",11,3,refused?47:0,0),receipt("new",5,4,0,1)),List.of(new OverlappingInitReport.Probe("old",ActionId.generated(12),refused?List.of():List.of(47,47,47))));}
    static OverlappingInitOracle oracle(){return new OverlappingInitOracle(RULE,"txn",P,"old",ActionRef.generated(11),"new",ActionRef.generated(5),ActionRef.generated(12),"held","init","commit","late","probe","end","old-state","new-state");}
    static boolean passed(List<ScenarioEvent> trace,Map<String,StateSnapshot> state,OverlappingInitReport r){try{return oracle().evaluate(new Evidence(trace,state,Optional.of(r))).passed();}catch(AssertionEvidenceException e){return false;}}
    static void verdict(){var t=trace(false);var w=witnesses(false);var r=report(false);check(passed(t,w,r));check(passed(trace(true),witnesses(true),report(true)));
        check(!passed(t,w,report(true)));check(!passed(trace(true),witnesses(true),r));
        var wrong=new HashMap<>(w);wrong.put("old-state",state(1));check(!passed(t,wrong,r));wrong=new HashMap<>(w);wrong.remove("old-state");check(!passed(t,wrong,r));
        var bad=new OverlappingInitReport(List.of(receipt("old",11,3,0,1),receipt("new",5,4,0,1)),r.probes());check(!passed(t,w,bad));
        var changed=new ArrayList<>(t);changed.set(3,request(4,"new",22,-1,0,OLD));check(!passed(changed,w,r));changed=new ArrayList<>(t);changed.set(11,new ScenarioEvent.ResponseReleased(id(12),12,Instant.EPOCH,HOLD,req("old"),HoldState.DISCARDED,HoldCause.SESSION_CLOSED,cause(3)));check(!passed(changed,w,r));
        changed=new ArrayList<>(t);changed.set(16,response(17,"stale0",0,0,16,OLD_DATA));check(!passed(changed,w,r));
        changed=new ArrayList<>(t);changed.set(15,request(16,"stale0",0,1,0,OLD_DATA));check(!passed(changed,w,r));
        changed=new ArrayList<>(t);changed.set(24,response(25,"final26",26,47,24,NEW));check(!passed(changed,w,r));
        changed=new ArrayList<>(t);changed.set(15,request(16,"stale0",0,0,0,NEW_DATA));check(!passed(changed,w,r));
        check(!passed(t.subList(0,t.size()-1),w,r));
    }
    static void receipts(){reject(()->new OverlappingInitReport.Init("old",ActionId.generated(3),ActionId.generated(3),0,OptionalLong.of(9),OptionalInt.of(0)));reject(()->new OverlappingInitReport.Init("old",ActionId.generated(4),ActionId.generated(3),0,OptionalLong.empty(),OptionalInt.of(0)));reject(()->new OverlappingInitReport.Init("old",ActionId.generated(4),ActionId.generated(3),47,OptionalLong.of(9),OptionalInt.of(0)));reject(()->new OverlappingInitReport.Probe("old",ActionId.generated(12),List.of(0,0,47)));reject(()->new OverlappingInitReport.Probe("old",ActionId.generated(12),List.of(0,47,0)));reject(()->new OverlappingInitReport.Probe("old",ActionId.generated(12),List.of(47)));reject(()->new OverlappingInitReport(List.of(receipt("old",11,3,0,0),receipt("new",11,4,0,1)),List.of()));reject(()->new AwaitTransactionInit("old",ActionRef.generated(0)));reject(()->new ProbeSupersededTransaction("old","old","x",1000));}
    public static void main(String[] args){count=0;verdict();receipts();System.out.println(count+" overlapping initialization contract checks passed");}
}
