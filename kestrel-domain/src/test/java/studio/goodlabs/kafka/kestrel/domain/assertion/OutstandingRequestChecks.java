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
import studio.goodlabs.kafka.kestrel.domain.fault.*;
import studio.goodlabs.kafka.kestrel.domain.kafka.*;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload;
import studio.goodlabs.kafka.kestrel.domain.state.*;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;

/** Executable evidence contracts, independent of network and JUnit dependencies. */
public final class OutstandingRequestChecks {
    private static final TopicPartition P=new TopicPartition("t",0);
    private static final PartitionReference REF=new PartitionReference(new TopicReference.Resolved("t"),0);
    private static final RuleId RULE=new RuleId("r");
    private static int checks;
    private static EventId e(long n){return new EventId("e"+n);}
    private static RequestId r(long n){return new RequestId("r"+n);}
    private static Optional<ConnectionId> conn(String id){return Optional.of(new ConnectionId(id));}
    private static void check(boolean result){checks++;if(!result)throw new AssertionError("unexpected verdict at check "+checks);}
    private static void reject(Runnable action){checks++;try{action.run();throw new AssertionError("expected rejection at check "+checks);}catch(IllegalArgumentException|AssertionEvidenceException expected){}}
    private static void fails(EvidenceAssertion a,Evidence evidence){checks++;try{if(a.evaluate(evidence).passed())throw new AssertionError("unexpected pass at check "+checks);}catch(AssertionEvidenceException expected){}}
    private static ScenarioEvent.RequestObserved member(long n,int api,int version,String member,OptionalInt generation,String connection){return new ScenarioEvent.RequestObserved(e(n),n,Instant.EPOCH,r(n),KafkaApiKey.of(api),(short)version,0,List.of(),false,Optional.empty(),Optional.empty(),Optional.of(new GroupMember("g",Optional.of(member),Optional.empty(),generation)),OptionalInt.empty(),false,conn(connection),OptionalInt.empty(),Optional.empty());}
    private static ScenarioEvent.RequestObserved produce(long n,int broker,int version,int acks,String connection){return new ScenarioEvent.RequestObserved(e(n),n,Instant.EPOCH,r(n),KafkaApiKey.of(0),(short)version,broker,List.of(REF),false,Optional.empty(),Optional.empty(),Optional.empty(),OptionalInt.empty(),false,conn(connection),OptionalInt.of(acks),Optional.empty());}
    private static ScenarioEvent.ResponseWritten groupAnswer(long n,long request,int error,String connection,long cause){return new ScenarioEvent.ResponseWritten(e(n),n,Instant.EPOCH,r(request),Optional.empty(),Optional.of(new ResponseErrors(Optional.of(KafkaErrorCode.of(error)),List.of(),false)),OptionalInt.empty(),conn(connection),Optional.of(e(cause)));}
    private static ScenarioEvent.ResponseWritten partitionAnswer(long n,long request,int error,String connection){return new ScenarioEvent.ResponseWritten(e(n),n,Instant.EPOCH,r(request),Optional.empty(),Optional.of(new ResponseErrors(Optional.empty(),List.of(new ResponseErrors.EntityError(new ResponseErrors.Entity.Partition(REF),KafkaErrorCode.of(error))),false)),OptionalInt.empty(),conn(connection),Optional.of(e(request)));}
    private static StateSnapshot group(long frontier,long epoch,String member){return new StateSnapshot(new StateQuery.GroupState("g"),new StateAnswer.Present(new StateValue.GroupStateValue("g",true,member.isEmpty()?"empty":"stable",epoch,member.isEmpty()?List.of():List.of(new StateValue.GroupMemberState(member,Optional.empty(),Map.of())))),OptionalLong.of(frontier),ConsistencyGuarantee.AT_LEAST_FRONTIER,"test");}
    private static StateSnapshot extent(long frontier){return new StateSnapshot(new StateQuery.PartitionOffsets(Set.of(P)),new StateAnswer.Present(new StateValue.PartitionOffsetsValue(Map.of(P,new StateValue.PartitionOffset(0,1,OptionalLong.of(1))))),OptionalLong.of(frontier),ConsistencyGuarantee.AT_LEAST_FRONTIER,"test");}
    private static OutstandingRequestReport.Member heartbeat(String actor,int ordinal,String member,int generation,int code){return new OutstandingRequestReport.Member(actor,ActionId.generated(ordinal),member,OptionalInt.of(generation),code,"",OptionalInt.empty());}
    private static OutstandingRequestReport.Member leave(){return new OutstandingRequestReport.Member("other",ActionId.generated(2),"m",OptionalInt.empty(),0,"",OptionalInt.empty());}
    private static Evidence evidence(List<ScenarioEvent> trace,Map<String,StateSnapshot> state,WorkloadObservations receipts){return new Evidence(trace,state,Optional.of(receipts));}
    private static List<ScenarioEvent> replace(List<ScenarioEvent> source,int index,ScenarioEvent replacement){var out=new ArrayList<>(source);out.set(index,replacement);return out;}
    private static void held(boolean replacement){
        int api=replacement?12:11;var generation=replacement?OptionalInt.of(1):OptionalInt.empty();
        var trace=List.<ScenarioEvent>of(member(1,api,replacement?3:5,"m",generation,"old"),new ScenarioEvent.FaultApplied(e(2),2,Instant.EPOCH,RULE,r(1),RequestPhase.BEFORE_SEND,"withhold-response",Optional.of(e(1))),new ScenarioEvent.ResponseWithheld(e(3),3,Instant.EPOCH,new HoldId("h"),RULE,r(1),Optional.of(e(2))),member(4,13,2,"m",OptionalInt.empty(),"other"),groupAnswer(5,4,0,"other",4),new ScenarioEvent.ResponseReleased(e(6),6,Instant.EPOCH,new HoldId("h"),r(1),HoldState.RELEASED,HoldCause.RELEASE_REQUESTED,Optional.of(e(3))),groupAnswer(7,1,0,"old",2));
        var receipt=replacement?heartbeat("old",1,"m",1,0):new OutstandingRequestReport.Member("old",ActionId.generated(1),"m",OptionalInt.empty(),0,"m",OptionalInt.of(2));
        var report=new OutstandingRequestReport(List.of(receipt,leave()),List.of());
        var w=new HashMap<String,StateSnapshot>();w.put("before",group(0,1,"m"));w.put("held",group(3,replacement?1:2,"m"));w.put("removed",group(5,2,""));w.put("after",group(7,3,replacement?"n":""));if(replacement)w.put("replacement",group(5,3,"n"));
        var o=new HeldMemberResponseOracle("g",RULE,"old",ActionRef.generated(1),api,"other",ActionRef.generated(2),"before","held","removed",replacement?"replacement":"removed","after",replacement);
        check(o.evaluate(evidence(trace,w,report)).passed());
        fails(o,evidence(replace(trace,3,member(4,13,2,"m",OptionalInt.empty(),"old")),w,report));
        fails(o,evidence(replace(trace,6,groupAnswer(7,1,25,"old",2)),w,report));
        fails(o,evidence(replace(trace,6,groupAnswer(7,1,0,"other",2)),w,report));
        fails(o,evidence(replace(trace,5,new ScenarioEvent.ResponseReleased(e(6),6,Instant.EPOCH,new HoldId("h"),r(1),HoldState.DISCARDED,HoldCause.CONNECTION_LOST,Optional.of(e(3)))),w,report));
        var wrong=new HashMap<>(w);wrong.put("removed",group(5,2,"m"));fails(o,evidence(trace,wrong,report));
        wrong=new HashMap<>(w);wrong.put("after",group(7,3,"m"));fails(o,evidence(trace,wrong,report));
        fails(o,evidence(trace,w,new OutstandingRequestReport(List.of(leave()),List.of())));
        if(replacement){wrong=new HashMap<>(w);wrong.put("replacement",group(5,1,"n"));fails(o,evidence(trace,wrong,report));}
    }
    private static void memberChecks(){
        var o=new MemberRequestOracle("g","old",ActionRef.generated(1),12,25,"before","after","retired","replacement","");
        var t=List.<ScenarioEvent>of(member(1,12,3,"m",OptionalInt.of(2),"old"),groupAnswer(2,1,25,"old",1));
        var w=Map.of("before",group(0,2,"n"),"after",group(2,2,"n"),"retired",group(0,1,"m"),"replacement",group(0,2,"n"));
        var p=new OutstandingRequestReport(List.of(heartbeat("old",1,"m",2,25)),List.of());
        check(o.evaluate(evidence(t,w,p)).passed());fails(o,evidence(replace(t,0,member(1,12,3,"m",OptionalInt.of(1),"old")),w,p));fails(o,evidence(replace(t,0,member(1,12,2,"m",OptionalInt.of(2),"old")),w,p));fails(o,evidence(replace(t,1,groupAnswer(2,1,0,"old",1)),w,p));
        fails(o,evidence(t,w,new OutstandingRequestReport(List.of(heartbeat("old",1,"n",2,25)),List.of())));
    }
    private static OutstandingRequestReport raw(boolean closed,int elapsed){return new OutstandingRequestReport(List.of(),List.of(new OutstandingRequestReport.Raw("writer",ActionId.generated(1),closed?OptionalInt.empty():OptionalInt.of(7),closed,1,closed?2:1,closed?2:1,elapsed)));}
    private static void rawChecks(){
        var o=new RawDisconnectOracle(RULE,"writer",ActionRef.generated(1),P,"before","completed","after",7,5000);
        var t=List.<ScenarioEvent>of(produce(1,0,12,-1,"old"),new ScenarioEvent.FaultApplied(e(2),2,Instant.EPOCH,RULE,r(1),RequestPhase.BEFORE_APPLY,"disconnect",Optional.of(e(1))),new ScenarioEvent.ConnectionClosed(e(3),3,Instant.EPOCH,ConnectionCloseReason.FAULT,Optional.of(r(1)),conn("old"),Optional.of(e(2))),produce(4,0,12,-1,"fresh"),partitionAnswer(5,4,0,"fresh"));
        var w=Map.of("before",extent(0),"completed",extent(3),"after",extent(5));
        check(o.evaluate(evidence(t,w,raw(false,100))).passed());check(o.evaluate(evidence(t,w,raw(true,100))).passed());fails(o,evidence(t,w,raw(true,5000)));
        fails(o,evidence(replace(t,2,new ScenarioEvent.ConnectionClosed(e(3),3,Instant.EPOCH,ConnectionCloseReason.FAULT,Optional.of(r(1)),conn("other"),Optional.of(e(2)))),w,raw(true,100)));
        fails(o,evidence(replace(t,3,produce(4,0,12,-1,"old")),w,raw(false,100)));
        fails(o,evidence(replace(t,4,partitionAnswer(5,4,6,"fresh")),w,raw(false,100)));
        fails(o,evidence(replace(t,4,partitionAnswer(5,1,0,"old")),w,raw(false,100)));
        reject(()->new OutstandingRequestReport.Raw("writer",ActionId.generated(1),OptionalInt.of(7),true,1,2,2,100));reject(()->new OutstandingRequestReport.Raw("writer",ActionId.generated(1),OptionalInt.empty(),true,1,1,1,100));reject(()->new OutstandingRequestReport.Raw("writer",ActionId.generated(1),OptionalInt.of(7),false,1,1,2,100));
        reject(()->new OutstandingRequestReport(List.of(leave(),leave()),List.of()));
    }
    private static void lifecycle(){
        var writer=Actor.producer("writer",1);var open=new OpenRawProducer("writer");var start=new StartRawProduce("writer",0,"A",2000,5000);var await=new AwaitRawProduce("writer",ActionRef.generated(2),10000);var verify=new CheckRawConnection("writer",ActionRef.generated(2));var close=new Close("writer");
        check(new PlanBuilder().operations(List.of(open,start,await,verify,close)).build("t",List.of(writer)).operations().size()==5);
        reject(()->new PlanBuilder().operations(List.of(open,start,close)).build("t",List.of(writer)));reject(()->new PlanBuilder().operations(List.of(open,start,await,close)).build("t",List.of(writer)));reject(()->new PlanBuilder().operations(List.of(open,start,new AwaitRawProduce("writer",ActionRef.generated(1),10000),verify,close)).build("t",List.of(writer)));reject(()->new PlanBuilder().operations(List.of(new Open("writer"),start,await,verify,close)).build("t",List.of(writer)));
        reject(()->new MemberRequest("old",MemberOperation.HEARTBEAT,"old","",false,1000));reject(()->new MemberRequest("old",MemberOperation.LEAVE,"old","other",false,1000));reject(()->new StartRawProduce("writer",0,"A",5000,5000));
    }
    private static void acknowledgments(){
        var o=new WireAcksOracle("writer",ActionRef.generated(1),"before","after",P,0,7,1,false);var w=Map.of("before",extent(0),"after",extent(4));var p=new WireAcksReport(List.of(new WireAcksReport.Receipt("writer",ActionId.generated(1),true,OptionalInt.of(0),"")));
        var t=List.<ScenarioEvent>of(produce(1,0,7,1,"a"),partitionAnswer(2,1,6,"a"),produce(3,0,7,1,"b"),partitionAnswer(4,3,0,"b"));check(o.evaluate(evidence(t,w,p)).passed());check(o.evaluate(evidence(replace(t,0,produce(1,1,7,1,"a")),w,p)).passed());/* a NOT_LEADER refusal comes from a broker that is not the leader: observed on the real run, attempt on broker 1, admitted write on broker 0 */fails(o,evidence(replace(t,2,produce(3,1,7,1,"b")),w,p));fails(o,evidence(replace(t,0,produce(1,0,8,1,"a")),w,p));fails(o,evidence(replace(t,0,produce(1,0,7,-1,"a")),w,p));fails(o,evidence(List.of(t.get(0),t.get(2),partitionAnswer(3,1,6,"a"),t.get(3)),w,p));
    }
    public static void main(String[] args){checks=0;held(false);held(true);memberChecks();rawChecks();lifecycle();acknowledgments();System.out.println(checks+" outstanding request and acknowledgment checks passed");}
}
