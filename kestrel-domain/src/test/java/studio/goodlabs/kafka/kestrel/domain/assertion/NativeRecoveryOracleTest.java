// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;
import java.time.*;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.assertion.*;
import studio.goodlabs.kafka.kestrel.domain.event.*;
import studio.goodlabs.kafka.kestrel.domain.fault.*;
import studio.goodlabs.kafka.kestrel.domain.kafka.*;
import studio.goodlabs.kafka.kestrel.domain.state.*;
import studio.goodlabs.kafka.kestrel.domain.scenario.*;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;
class NativeRecoveryOracleTest {
 static final TopicPartition P=new TopicPartition("t",0);
 static final PartitionReference REF=new PartitionReference(new TopicReference.Resolved("t"),0);
 static final RuleId RULE=new RuleId("fault"); static final HoldId HOLD=new HoldId("hold");
 static int checks;
 static EventId e(long n){return new EventId("e"+n);} static RequestId r(long n){return new RequestId("r"+n);}
 static void check(boolean v){checks++;if(!v)throw new AssertionError("check "+checks);}
 static void reject(Runnable run){checks++;try{run.run();throw new AssertionError("expected refusal "+checks);}catch(IllegalArgumentException|AssertionEvidenceException ok){}}
 static ScenarioEvent.RequestObserved req(long n,int api,int broker,String member){return new ScenarioEvent.RequestObserved(e(n),n,Instant.EPOCH,r(n),KafkaApiKey.of(api),(short)4,broker,api==1?List.of(REF):List.of(),false,Optional.empty(),Optional.empty(),member.isEmpty()?Optional.empty():Optional.of(new GroupMember("g",Optional.of(member),Optional.empty(),OptionalInt.of(1))),OptionalInt.empty(),false,Optional.of(new ConnectionId("c"+broker)),Optional.empty());}
 static ScenarioEvent.ResponseWritten resp(long n,long request,int code,boolean partition){return new ScenarioEvent.ResponseWritten(e(n),n,Instant.EPOCH,r(request),Optional.empty(),Optional.of(new ResponseErrors(partition?Optional.empty():Optional.of(KafkaErrorCode.of(code)),partition?List.of(new ResponseErrors.EntityError(new ResponseErrors.Entity.Partition(REF),KafkaErrorCode.of(code))):List.of(),false)),OptionalInt.empty(),Optional.of(e(request)));}
 static StateSnapshot topology(long n,int broker){return new StateSnapshot(new StateQuery.Topology(Set.of(),Set.of("g")),new StateAnswer.Present(new StateValue.TopologyValue(List.of(0,1),List.of(),List.of(new StateValue.GroupCoordinator("g",broker)))),OptionalLong.of(n),ConsistencyGuarantee.AT_LEAST_FRONTIER,"test");}
 static StateSnapshot membership(long n,String member){return new StateSnapshot(new StateQuery.GroupState("g"),new StateAnswer.Present(new StateValue.GroupStateValue("g",true,member.isEmpty()?"Empty":"Stable",1,member.isEmpty()?List.of():List.of(new StateValue.GroupMemberState(member,Optional.empty(),Map.of("t",Set.of(0)))))),OptionalLong.of(n),ConsistencyGuarantee.AT_LEAST_FRONTIER,"test");}
 static Evidence evidence(List<ScenarioEvent> events,Map<String,StateSnapshot> witnesses){return new Evidence(events,witnesses,Optional.empty());}
 static void groups(){
  var o=new GroupResponseOracle("g","before","after","before",List.of(12),82,List.of(12));
  var w=Map.of("before",topology(0,0),"after",topology(2,0));
  check(o.evaluate(evidence(List.of(req(1,12,0,"old"),resp(2,1,82,false)),w)).passed());
  check(!o.evaluate(evidence(List.of(req(1,12,1,"old"),resp(2,1,82,false)),w)).passed());
  check(!o.evaluate(evidence(List.of(req(1,12,0,"old"),resp(2,1,0,false)),w)).passed());
  check(!o.evaluate(evidence(List.of(req(1,12,0,"old"),resp(2,1,82,false),req(3,12,0,"new")),Map.of("before",topology(0,0),"after",topology(3,0)))).passed());
  var outage=new GroupOutageOracle("g","initial","expired","route");
  var close=new ScenarioEvent.ConnectionClosed(e(2),2,Instant.EPOCH,ConnectionCloseReason.BROKER_UNAVAILABLE,Optional.empty(),Optional.of(new ConnectionId("c0")),Optional.empty());
  var ow=Map.of("initial",membership(0,"old"),"route",topology(1,0),"expired",membership(3,""));
  check(outage.evaluate(evidence(List.of(req(1,12,0,"old"),close,req(3,12,1,"other")),ow)).passed());
  check(!outage.evaluate(evidence(List.of(req(1,12,0,"old"),close,req(3,12,1,"old")),ow)).passed());
  check(!outage.evaluate(evidence(List.of(req(1,12,0,"old"),req(2,12,0,"old"),req(3,12,1,"other")),ow)).passed());
  check(!outage.evaluate(evidence(List.of(req(1,12,0,"old"),close,req(3,12,1,"other")),Map.of("initial",membership(0,"old"),"route",topology(1,0),"expired",membership(3,"new")))).passed());
 }
 static void faults(){
  var o=new FaultResultOracle(RULE,KafkaApiKey.of(1),RequestPhase.BEFORE_SEND,Optional.of(P),OptionalInt.of(1));
  var a=new ScenarioEvent.FaultApplied(e(2),2,Instant.EPOCH,RULE,r(1),RequestPhase.BEFORE_SEND,"patch-response",Optional.of(e(1)));
  check(o.evaluate(evidence(List.of(req(1,1,0,""),a,resp(3,1,1,true)),Map.of())).passed());
  check(!o.evaluate(evidence(List.of(req(1,1,0,""),a,resp(3,1,0,true)),Map.of())).passed());
  check(!o.evaluate(evidence(List.of(req(1,1,0,""),a),Map.of())).passed());
  var hold=new FaultResultOracle(RULE,KafkaApiKey.of(22),RequestPhase.BEFORE_SEND,Optional.empty(),OptionalInt.empty());
  var h=new ScenarioEvent.FaultApplied(e(2),2,Instant.EPOCH,RULE,r(1),RequestPhase.BEFORE_SEND,"withhold-response",Optional.of(e(1)));
  var held=new ScenarioEvent.ResponseWithheld(e(3),3,Instant.EPOCH,HOLD,RULE,r(1),Optional.of(e(2)));
  var lost=new ScenarioEvent.ResponseReleased(e(4),4,Instant.EPOCH,HOLD,r(1),HoldState.DISCARDED,HoldCause.CONNECTION_LOST,Optional.of(e(3)));
  check(hold.evaluate(evidence(List.of(req(1,22,0,""),h,held,lost),Map.of())).passed());
  check(!hold.evaluate(evidence(List.of(req(1,22,0,""),h,held),Map.of())).passed());
  check(!hold.evaluate(evidence(List.of(req(1,22,0,""),h,held,lost,resp(5,1,0,false)),Map.of())).passed());
 }
 static ScenarioEvent.RequestObserved produce(long n,int epoch,int sequence){return new ScenarioEvent.RequestObserved(e(n),n,Instant.EPOCH,r(n),KafkaApiKey.of(0),(short)9,0,List.of(REF),false,Optional.of(new ProducerIdentity(5,(short)epoch,Optional.empty(),List.of(new ProducerIdentity.ProducedBatch(REF,sequence)),false)),Optional.empty(),Optional.empty(),OptionalInt.empty(),false,Optional.of(new ConnectionId("c0")),Optional.empty());}
 static StateSnapshot offset(long n,long offset){return new StateSnapshot(new StateQuery.PartitionOffsets(Set.of(P)),new StateAnswer.Present(new StateValue.PartitionOffsetsValue(Map.of(P,new StateValue.PartitionOffset(0,offset,OptionalLong.empty())))),OptionalLong.of(n),ConsistencyGuarantee.AT_LEAST_FRONTIER,"test");}
 static void cold(){
  var oracle=new ProducerReinitializationOracle(P,RULE,"before","after",8,true);
  var events=new ArrayList<ScenarioEvent>(List.of(req(1,22,0,""),resp(2,1,0,false),produce(3,0,0),new ScenarioEvent.FaultApplied(e(4),4,Instant.EPOCH,RULE,r(3),RequestPhase.BEFORE_APPLY,"return-error",Optional.of(e(3))),resp(5,3,59,true),produce(6,1,0),resp(7,6,0,true)));
  var witnesses=Map.of("before",offset(0,0),"after",offset(7,1));
  check(oracle.evaluate(evidence(events,witnesses)).passed());
  events.set(1,resp(2,1,15,false));check(!oracle.evaluate(evidence(events,witnesses)).passed());
  events.set(1,resp(2,1,0,false));events.set(2,produce(3,0,1));check(!oracle.evaluate(evidence(events,witnesses)).passed());
  events.set(2,produce(3,0,0));events.set(5,produce(6,1,1));check(!oracle.evaluate(evidence(events,witnesses)).passed());
 }
 static void validation(){
  // a poll that must end in one error states that error and no policy (the statement, not the request)
  reject(()->new ActionAnswerOracle.Polled(studio.goodlabs.kafka.kestrel.domain.identity.ActionRef.generated(1),new ActionAnswerOracle.ErrorOnly(1),ActionAnswerOracle.PollErrors.DATA_LOSS_ONLY));
  reject(()->new CheckConsumerErrors("reader",OptionalInt.empty(),true,1000));
  reject(()->new Step.AwaitFaultMatched(RULE,Duration.ZERO));
  reject(()->new Step.AwaitGroupEmpty("same","same","g",Duration.ofSeconds(1)));
  check(Steps.problem(List.of(new Step.AwaitFaultMatched(RULE,Duration.ofSeconds(1)))).isPresent());
  check(Steps.problem(List.of(new Step.AwaitGroupEmpty("empty","missing","g",Duration.ofSeconds(1)))).isPresent());
 }
 @org.junit.jupiter.api.Test void nativeRecoveryEvidenceContracts(){groups();faults();cold();validation();}
}
