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
import studio.goodlabs.kafka.kestrel.domain.fault.*;
import studio.goodlabs.kafka.kestrel.domain.kafka.*;
import studio.goodlabs.kafka.kestrel.domain.state.*;
import studio.goodlabs.kafka.kestrel.domain.scenario.*;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;
class OutageWireContractTest {
 static final TopicPartition P=new TopicPartition("t",0), Q=new TopicPartition("u",0);
 static final PartitionReference REF=new PartitionReference(new TopicReference.Resolved("t"),0), OTHER=new PartitionReference(new TopicReference.Resolved("u"),0);
 static final RuleId RULE=new RuleId("fault"); static int checks;
 static EventId e(long n){return new EventId("e"+n);} static RequestId r(long n){return new RequestId("r"+n);}
 static void check(boolean v){checks++;if(!v)throw new AssertionError("check "+checks);}
 static void reject(Runnable run){checks++;try{run.run();throw new AssertionError("expected refusal "+checks);}catch(IllegalArgumentException|AssertionEvidenceException ok){}}
 static StateSnapshot stats(long n,int broker,long accepted,long rejected){return new StateSnapshot(new StateQuery.ConnectionStats(Set.of(broker)),new StateAnswer.Present(new StateValue.ConnectionStatsValue(Map.of(broker,new StateValue.ConnectionCounts(accepted,rejected,0,OptionalLong.empty(),OptionalLong.empty())))),OptionalLong.of(n),ConsistencyGuarantee.AT_LEAST_FRONTIER,"test");}
 static StateSnapshot offset(long n){return new StateSnapshot(new StateQuery.PartitionOffsets(Set.of(P,Q)),new StateAnswer.Present(new StateValue.PartitionOffsetsValue(Map.of(P,new StateValue.PartitionOffset(0,1,OptionalLong.empty()),Q,new StateValue.PartitionOffset(0,1,OptionalLong.empty())))),OptionalLong.of(n),ConsistencyGuarantee.AT_LEAST_FRONTIER,"test");}
 static Evidence evidence(List<ScenarioEvent> events,Map<String,StateSnapshot> witnesses){return new Evidence(events,witnesses,Optional.empty());}
 static ScenarioEvent.RequestObserved req(long n,int broker,int version,int acks,List<PartitionReference> refs,boolean truncated){return new ScenarioEvent.RequestObserved(e(n),n,Instant.EPOCH,r(n),KafkaApiKey.of(0),(short)version,broker,refs,truncated,Optional.empty(),Optional.empty(),Optional.empty(),OptionalInt.empty(),false,Optional.of(new ConnectionId("c"+broker)),OptionalInt.of(acks),Optional.empty());}
 static ScenarioEvent.ResponseWritten resp(long n,long request,List<ResponseErrors.EntityError> errors,boolean truncated){return new ScenarioEvent.ResponseWritten(e(n),n,Instant.EPOCH,r(request),Optional.empty(),Optional.of(new ResponseErrors(Optional.empty(),errors,truncated)),OptionalInt.empty(),Optional.of(e(request)));}
 static ResponseErrors.EntityError error(PartitionReference p,int code){return new ResponseErrors.EntityError(new ResponseErrors.Entity.Partition(p),KafkaErrorCode.of(code));}
 static void refusals(){
  var a=stats(0,1,2,5);var b=stats(1,1,2,7);check(ConnectionRejectionEvidence.delta(a,b,1)==2);check(ConnectionRejectionEvidence.delta(a,a,1)==0);
  reject(()->ConnectionRejectionEvidence.delta(a,stats(1,1,2,4),1));reject(()->ConnectionRejectionEvidence.delta(a,stats(1,1,1,7),1));reject(()->ConnectionRejectionEvidence.delta(b,a,1));reject(()->ConnectionRejectionEvidence.delta(a,stats(1,0,2,7),1));
  var o=new ConnectionRejectionOracle("before","after",1,2);check(o.evaluate(evidence(List.of(),Map.of("before",a,"after",b))).passed());check(!o.evaluate(evidence(List.of(),Map.of("before",a,"after",a))).passed());reject(()->new Step.AwaitConnectionRejection("same","same",1,1,Duration.ofSeconds(1)));reject(()->new ConnectionRejectionOracle("a","b",1,0));
 }
 static Evidence batch(List<ScenarioEvent> events,Map<TopicPartition,Integer> result){return new Evidence(events,Map.of("before",offset(0),"after",offset(events.size())),Optional.of(new BatchProduceReport(List.of(new BatchProduceReport.Receipt("wire",ActionId.generated(1),result)))));}
 static void batches(){
  var oracle=new BatchProduceOracle("wire",ActionRef.generated(1),"before","after",0,7,-1,Set.of(P,Q));var errors=List.of(error(REF,0),error(OTHER,6));var result=Map.of(P,0,Q,6);var request=req(1,0,7,-1,List.of(REF,OTHER),false);var response=resp(2,1,errors,false);var events=List.<ScenarioEvent>of(request,response);
  check(oracle.evaluate(batch(events,result)).passed());check(!oracle.evaluate(batch(events,Map.of(P,0,Q,5))).passed());check(!oracle.evaluate(batch(List.of(req(1,1,7,-1,List.of(REF,OTHER),false),response),result)).passed());check(!oracle.evaluate(batch(List.of(req(1,0,7,1,List.of(REF,OTHER),false),response),result)).passed());check(!oracle.evaluate(batch(List.of(req(1,0,8,-1,List.of(REF,OTHER),false),response),result)).passed());check(!oracle.evaluate(batch(List.of(req(1,0,7,-1,List.of(REF),false),response),result)).passed());check(!oracle.evaluate(batch(List.of(request),result)).passed());
  reject(()->oracle.evaluate(batch(List.of(req(1,0,7,-1,List.of(REF,OTHER),true),response),result)));reject(()->oracle.evaluate(batch(List.of(request,resp(2,1,errors,true)),result)));reject(()->oracle.evaluate(evidence(events,Map.of("before",offset(0),"after",offset(2)))));check(!oracle.evaluate(batch(List.of(request,resp(2,1,List.of(error(REF,0)),false)),result)).passed());
 }
 static void patches(){var o=new AppliedResponseOracle(RULE,KafkaApiKey.of(0),P,"before","after",0,OptionalInt.of(7));var request=req(1,0,7,-1,List.of(REF),false);var fault=new ScenarioEvent.FaultApplied(e(2),2,Instant.EPOCH,RULE,r(1),RequestPhase.BEFORE_SEND,"patch-response",Optional.of(e(1)));var response=resp(3,1,List.of(error(REF,0)),false);var w=Map.of("before",offset(0),"after",offset(3));check(o.evaluate(evidence(List.of(request,fault,response),w)).passed());check(!o.evaluate(evidence(List.of(request,fault),Map.of("before",offset(0),"after",offset(2)))).passed());check(!o.evaluate(evidence(List.of(req(1,1,7,-1,List.of(REF),false),fault,response),w)).passed());check(!o.evaluate(evidence(List.of(req(1,0,8,-1,List.of(REF),false),fault,response),w)).passed());}
 static void lifecycle(){var actor=Actor.subscribedConsumer("reader");var open=new OpenAbandonablePoll("reader",30000);var reset=new ResetAbandonablePoll("reader",15000);check(new PlanBuilder().operations(List.of(open,reset)).build("t",List.of(actor)).operations().size()==2);reject(()->new PlanBuilder().operations(List.of(open,new Close("reader"))).build("t",List.of(actor)));reject(()->new PlanBuilder().operations(List.of(open,new JoinPollWindow("reader"),new Close("reader"))).build("t",List.of(actor)));reject(()->new PlanBuilder().operations(List.of(new Open("reader"),reset)).build("t",List.of(actor)));reject(()->new PlanBuilder().operations(List.of(open,reset,reset)).build("t",List.of(actor)));reject(()->new OpenAbandonablePoll("reader",0));reject(()->new WireBatchProduce("wire",7,0,List.of(new ProduceEntity(P,"x")),1000));}
 @org.junit.jupiter.api.Test void outageWireContracts(){refusals();batches();patches();lifecycle();}
}
