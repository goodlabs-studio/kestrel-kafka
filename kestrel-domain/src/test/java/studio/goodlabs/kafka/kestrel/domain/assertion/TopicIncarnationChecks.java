// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package studio.goodlabs.kafka.kestrel.domain.assertion;

import studio.goodlabs.kafka.kestrel.domain.scenario.PlanBuilder;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import java.time.Instant;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.event.*;
import studio.goodlabs.kafka.kestrel.domain.kafka.*;
import studio.goodlabs.kafka.kestrel.domain.state.*;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;

public final class TopicIncarnationChecks {
    private static final TopicPartition P=new TopicPartition("t",0);
    private static final String OLD="00000000000000000000000000000001", NEW="00000000000000000000000000000002";
    private static final Optional<ConnectionId> CONN=Optional.of(new ConnectionId("wire"));
    private static final RequestId R=new RequestId("r");
    private static int checks;
    private static void check(boolean ok){checks++;if(!ok)throw new AssertionError("check "+checks);}
    private static void reject(Runnable r){checks++;try{r.run();throw new AssertionError("expected refusal "+checks);}catch(IllegalArgumentException|AssertionEvidenceException expected){}}
    private static void fails(TopicIdFetchOracle o,Evidence e){checks++;try{if(o.evaluate(e).passed())throw new AssertionError("unexpected pass "+checks);}catch(AssertionEvidenceException expected){}}
    private static StateSnapshot layout(String id,long seq){return new StateSnapshot(new StateQuery.Topology(Set.of("t"),Set.of()),new StateAnswer.Present(new StateValue.TopologyValue(List.of(0,1),List.of(new StateValue.TopicTopology("t",true,id,1,List.of(new StateValue.PartitionLeader(0,1,OptionalInt.empty())))),List.of())),OptionalLong.of(seq),ConsistencyGuarantee.AT_LEAST_FRONTIER,"test");}
    private static StateSnapshot extent(long seq){return new StateSnapshot(new StateQuery.PartitionOffsets(Set.of(P)),new StateAnswer.Present(new StateValue.PartitionOffsetsValue(Map.of(P,new StateValue.PartitionOffset(0,2,OptionalLong.of(2))))),OptionalLong.of(seq),ConsistencyGuarantee.AT_LEAST_FRONTIER,"test");}
    private static ScenarioEvent.RequestObserved request(PartitionReference ref,int version,int broker){return new ScenarioEvent.RequestObserved(new EventId("e1"),1,Instant.EPOCH,R,KafkaApiKey.of(1),(short)version,broker,List.of(ref),false,Optional.empty(),Optional.empty(),Optional.empty(),OptionalInt.empty(),false,CONN,OptionalInt.empty(),Optional.empty());}
    private static ScenarioEvent.ResponseWritten reply(PartitionReference ref,int code,boolean truncated,Optional<ConnectionId> conn){return new ScenarioEvent.ResponseWritten(new EventId("e2"),2,Instant.EPOCH,R,Optional.empty(),Optional.of(new ResponseErrors(Optional.of(KafkaErrorCode.of(0)),List.of(new ResponseErrors.EntityError(new ResponseErrors.Entity.Partition(ref),KafkaErrorCode.of(code))),truncated)),OptionalInt.empty(),conn,Optional.of(new EventId("e1")));}
    private static TopicIdFetchReport receipt(String id,int code,long hwm,int bytes,String token){return new TopicIdFetchReport(List.of(new TopicIdFetchReport.Receipt("wire",ActionId.legacy(4),0,id,code,hwm,bytes,token)));}
    private static Evidence evidence(List<ScenarioEvent> trace,Map<String,StateSnapshot> state,TopicIdFetchReport receipts){return new Evidence(trace,state,Optional.of(receipts));}
    private static void verdict(boolean retired){
        int code=retired?100:0;String id=retired?OLD:NEW;
        var ref=new PartitionReference(retired?new TopicReference.Unresolved(OLD):new TopicReference.Resolved("t"),0);
        var wrong=new PartitionReference(new TopicReference.Resolved("other"),0);
        var oracle=new TopicIdFetchOracle("wire",ActionRef.legacy(4),P,"source","current","before","after",code,retired?OptionalLong.empty():OptionalLong.of(2),!retired,retired?"":"new1");
        var state=Map.of("source",layout(id,0),"current",layout(NEW,0),"before",extent(0),"after",extent(2));
        var trace=List.<ScenarioEvent>of(request(ref,13,1),reply(ref,code,false,CONN));
        var good=receipt(id,code,retired?-1:2,retired?0:20,retired?"":"new1");
        check(oracle.evaluate(evidence(trace,state,good)).passed());
        fails(oracle,evidence(List.of(request(ref,16,1),trace.get(1)),state,good));
        fails(oracle,evidence(List.of(request(ref,13,0),trace.get(1)),state,good));
        fails(oracle,evidence(List.of(request(wrong,13,1),trace.get(1)),state,good));
        fails(oracle,evidence(List.of(trace.get(0),reply(ref,1,false,CONN)),state,good));
        fails(oracle,evidence(List.of(trace.get(0),reply(wrong,code,false,CONN)),state,good));
        fails(oracle,evidence(List.of(trace.get(0),reply(ref,code,true,CONN)),state,good));
        fails(oracle,evidence(List.of(trace.get(0),reply(ref,code,false,Optional.of(new ConnectionId("other")))),state,good));
        fails(oracle,evidence(List.of(trace.get(0)),state,good));
        fails(oracle,evidence(trace,state,receipt(retired?NEW:OLD,code,2,20,retired?"":"new1")));
        if(!retired){fails(oracle,evidence(trace,state,receipt(id,0,3,20,"new1")));fails(oracle,evidence(trace,state,receipt(id,0,2,0,"")));fails(oracle,evidence(trace,state,receipt(id,0,2,20,"wrong")));}
        else {var reused=new HashMap<>(state);reused.put("current",layout(OLD,0));fails(oracle,evidence(trace,reused,good));}
    }
    private static void lifecycle(){
        var wire=Actor.wire("wire");var metadata=new WireMetadata("wire","t",12,0,List.of(new MetadataPartition(0,0,OptionalInt.empty(),List.of(),List.of())),List.of(),10000);
        var fetch=new WirePartitionRead("wire",0,PartitionReadOperation.FETCH,13,-1,0,1000,Optional.of(ActionRef.legacy(2)),0,OptionalLong.of(2),true,"new1");
        check(PlanBuilder.legacy("t",List.of(wire),List.of(new Open("wire"),metadata,new WireConnect("wire",0,1000),fetch,new Close("wire"))).requiresTopicIncarnation());
        reject(()->PlanBuilder.legacy("t",List.of(wire),List.of(new Open("wire"),new WireConnect("wire",0,1000),fetch,new Close("wire"))));
        reject(()->new WirePartitionRead("wire",0,PartitionReadOperation.FETCH,13,-1,0,1000,Optional.empty(),0,OptionalLong.empty(),false,""));
        reject(()->new WirePartitionRead("wire",0,PartitionReadOperation.FETCH,16,-1,0,1000,Optional.of(ActionRef.legacy(2)),0,OptionalLong.empty(),false,""));
        reject(()->new WirePartitionRead("wire",0,PartitionReadOperation.FETCH,13,-1,100,1000,Optional.of(ActionRef.legacy(2)),0,OptionalLong.of(2),false,""));
        reject(()->new PollRecords("reader",List.of(new OffsetValue(0,0,"value")),0,1000,false,false,PollErrors.STRICT,true));
        reject(()->new PollRecords("reader",List.of(new OffsetValue(0,0,"")),0,1000,true,false,PollErrors.STRICT,true));
        reject(()->new TopicIdFetchReport.Receipt("wire",ActionId.legacy(1),0,"00000000000000000000000000000000",0,2,10,"x"));
    }
    public static void main(String[] args){checks=0;verdict(false);verdict(true);lifecycle();System.out.println(checks+" topic incarnation contract checks passed");}
}
