// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package studio.goodlabs.kafka.kestrel.domain.assertion;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import java.time.*;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.assertion.*;
import studio.goodlabs.kafka.kestrel.domain.event.*;
import studio.goodlabs.kafka.kestrel.domain.kafka.*;
import studio.goodlabs.kafka.kestrel.domain.state.*;
import studio.goodlabs.kafka.kestrel.domain.scenario.*;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;
public class ControllerContractTest {
 @org.junit.jupiter.api.Test void verifiesControllerAndCapacityContracts(){count=0;main(new String[0]);}
 static final TopicPartition P=new TopicPartition("t",0);
 static int count;
 static void check(boolean b){if(!b)throw new AssertionError("check "+(count+1));count++;}
 static void reject(Runnable r){try{r.run();throw new AssertionError("expected refusal "+(count+1));}catch(IllegalArgumentException|AssertionEvidenceException expected){count++;}}
 static StateSnapshot state(long n){return new StateSnapshot(new StateQuery.PartitionOffsets(Set.of(P)),new StateAnswer.Present(new StateValue.PartitionOffsetsValue(Map.of(P,new StateValue.PartitionOffset(0,0,OptionalLong.empty())))),OptionalLong.of(n),ConsistencyGuarantee.AT_LEAST_FRONTIER,"test");}
 static ScenarioEvent.RequestObserved request(long n,int broker,boolean unknown){return new ScenarioEvent.RequestObserved(new EventId("e"+n),n,Instant.EPOCH,new RequestId("r"+n),KafkaApiKey.of(19),(short)5,broker,List.of(),false,Optional.empty(),Optional.empty(),Optional.empty(),OptionalInt.empty(),unknown,Optional.of(new ConnectionId("c")),Optional.empty());}
 static ScenarioEvent.ResponseWritten response(long n,long request,String topic,int code,boolean truncated){return new ScenarioEvent.ResponseWritten(new EventId("e"+n),n,Instant.EPOCH,new RequestId("r"+request),Optional.empty(),Optional.of(new ResponseErrors(Optional.empty(),List.of(new ResponseErrors.EntityError(new ResponseErrors.Entity.Topic(new TopicReference.Resolved(topic)),KafkaErrorCode.of(code))),truncated)),OptionalInt.empty(),Optional.of(new EventId("e"+request)));}
 static ScenarioEvent.ControllerRequestDelegated delegate(long n,long request,int from,int to){return new ScenarioEvent.ControllerRequestDelegated(new EventId("e"+n),n,Instant.EPOCH,new RequestId("r"+request),19,from,to,Optional.of(new EventId("e"+request)));}
 static Evidence evidence(List<ScenarioEvent> trace,int broker,String topic,int attempts){return new Evidence(trace,Map.of("before",state(0),"after",state(trace.size())),Optional.of(new ControllerExchangeReport(List.of(new ControllerExchangeReport.Receipt("native",ActionId.generated(2),broker,topic,attempts)))));}
 public static void main(String[] args){
  var probe=new ControllerExchange("wire",false,0,"",0,false,1000); var create=new ControllerExchange("wire",true,1,"topic",2,true,1000);
  check(new PlanBuilder().operations(List.of(new Open("wire"),probe,create,new Close("wire"))).build("t",List.of(Actor.wire("wire"))).operations().size()==4);
  reject(()->new ControllerExchange("wire",false,0,"bad",0,false,1000));reject(()->new ControllerExchange("wire",true,1,"topic",2,false,1000));reject(()->new ControllerExchange("wire",true,-1,"topic",1,false,1000));reject(()->new ControllerExchange("wire",true,1,"bad prefix",1,false,1000));reject(()->new PlanBuilder().operations(List.of(probe)).build("t",List.of(Actor.wire("wire"))));
  var direct=new ControllerCreateOracle("native",ActionRef.generated(2),"before","after",0,0);var follow=new ControllerCreateOracle("native",ActionRef.generated(2),"before","after",1,0);
  check(direct.evaluate(evidence(List.of(request(1,0,false),response(2,1,"topic-1",0,false)),0,"topic-1",1)).passed());
  var correct=List.<ScenarioEvent>of(request(1,1,false),delegate(2,1,1,0),response(3,1,"topic-2",0,false));
  check(follow.evaluate(evidence(correct,1,"topic-2",2)).passed());
  check(!follow.evaluate(evidence(List.of(request(1,0,false),response(2,1,"topic-2",0,false)),1,"topic-2",2)).passed());
  check(!follow.evaluate(evidence(List.of(request(1,1,false),response(2,1,"topic-2",0,false)),1,"topic-2",2)).passed());
  check(!follow.evaluate(evidence(List.of(request(1,1,false),delegate(2,1,1,2),response(3,1,"topic-2",0,false)),1,"topic-2",2)).passed());
  check(!follow.evaluate(evidence(List.of(request(1,1,false),delegate(2,1,1,0),response(3,1,"topic-2",6,false)),1,"topic-2",2)).passed());
  check(!follow.evaluate(evidence(correct,1,"other",2)).passed());
  check(!follow.evaluate(evidence(correct,0,"topic-2",2)).passed());
  reject(()->follow.evaluate(evidence(List.of(request(1,1,false)),1,"topic-2",2)));
  reject(()->follow.evaluate(evidence(List.of(request(1,1,true),delegate(2,1,1,0),response(3,1,"topic-2",0,false)),1,"topic-2",2)));
  reject(()->follow.evaluate(evidence(List.of(request(1,1,false),delegate(2,1,1,0),response(3,1,"topic-2",0,true)),1,"topic-2",2)));
  reject(()->follow.evaluate(new Evidence(correct,Map.of("before",state(0),"after",state(3)),Optional.empty())));
  check(!follow.evaluate(evidence(List.of(request(1,1,false),delegate(2,1,1,0),response(3,1,"topic-2",0,false),request(4,1,false),delegate(5,4,1,0),response(6,4,"topic-2",0,false)),1,"topic-2",2)).passed());
  check(!direct.evaluate(evidence(List.of(request(1,0,false),response(2,1,"topic-1",0,false),request(3,0,false),response(4,3,"different",0,false)),0,"topic-1",1)).passed());
  var capacity=Catalogue.instantiate("consumer.group-capacity-retained","5",Map.of());check(capacity.scenario().cluster().target().brokerSettings().equals(Map.of("group.max.size","1")));
  check(capacity.actorWorkload().orElseThrow().operations().stream().filter(BindGroupCoordinator.class::isInstance).count()==2);check(capacity.actorWorkload().orElseThrow().operations().stream().filter(LookupCoordinator.class::isInstance).count()==1);
  System.out.println(count+" controller and group-capacity contract checks passed");
 }
}
