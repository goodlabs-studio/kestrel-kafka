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
class TransactionResolutionOracleTest {
 static final TopicPartition P=new TopicPartition("t",0), Q=new TopicPartition("t",1), IN=new TopicPartition("input",0);
 static final PartitionReference REF=new PartitionReference(new TopicReference.Resolved("t"),0);
 static final RuleId RULE=new RuleId("fault"); static int checks;
 static EventId e(long n){return new EventId("e"+n);} static RequestId r(long n){return new RequestId("r"+n);}
 static void check(boolean v){checks++;if(!v)throw new AssertionError("check "+checks);}
 static void reject(Runnable run){checks++;try{run.run();throw new AssertionError("expected refusal "+checks);}catch(IllegalArgumentException|AssertionEvidenceException ok){}}
 static StateSnapshot log(TopicPartition p,List<String> values,boolean complete,ReadIsolation isolation){var records=new ArrayList<StateValue.LogRecord>();for(var s:values)records.add(new StateValue.LogRecord(records.size(),null,s.getBytes(java.nio.charset.StandardCharsets.UTF_8)));return new StateSnapshot(new StateQuery.LogRead(p,8,isolation),new StateAnswer.Present(new StateValue.LogValue(0,records.size(),records,complete)),OptionalLong.empty(),ConsistencyGuarantee.UNORDERED,"test");}
 static StateSnapshot offset(Long n){return new StateSnapshot(new StateQuery.CommittedOffsets("g",Set.of(IN)),new StateAnswer.Present(new StateValue.CommittedOffsetsValue(n==null?Map.of():Map.of(IN,n))),OptionalLong.empty(),ConsistencyGuarantee.UNORDERED,"test");}
 static TransactionResolutionReport.Resolution receipt(boolean committed){return new TransactionResolutionReport.Resolution("writer",ActionId.generated(3),true,"",true,committed,committed?"":"refusal",!committed,"");}
 static ActorReadReport readReport(Map<String,List<String>> reads){return new ActorReadReport(reads.entrySet().stream().map(e->{var p=e.getKey().equals("a")?P:Q;var seen=new ArrayList<ActorReadReport.ObservedRecord>();for(var v:e.getValue())seen.add(new ActorReadReport.ObservedRecord(p.topic(),p.partition(),seen.size(),null,v));return new ActorReadReport.Read(ActionId.generated(e.getKey().equals("a")?4:5),ActorReadReport.Kind.READ_WINDOW,ReadIsolation.READ_COMMITTED,0,seen);}).toList());}
 static Evidence branch(boolean commit,List<String> a,List<String> b,Long off,Map<String,List<String>> reads){return new Evidence(List.of(),Map.of("a",log(P,a,true,ReadIsolation.READ_COMMITTED),"b",log(Q,b,true,ReadIsolation.READ_COMMITTED),"offset",offset(off)),Optional.of(new WorkloadObservationBundle(List.of(new TransactionResolutionReport(List.of(receipt(commit)),List.of()),readReport(reads)))));}
 static void branches(){var o=new TransactionResolutionOracle("writer",ActionRef.generated(3),List.of(new TransactionResolutionOracle.Log("a",ActionRef.generated(4),P,List.of("a"),List.of()),new TransactionResolutionOracle.Log("b",ActionRef.generated(5),Q,List.of("b"),List.of())),Optional.of(new TransactionResolutionOracle.Offset("offset","g",IN,1)));var all=Map.of("a",List.of("a"),"b",List.of("b"));Map<String,List<String>> none=Map.of("a",List.of(),"b",List.of());
  check(o.evaluate(branch(true,List.of("a"),List.of("b"),1L,all)).passed());check(o.evaluate(branch(false,List.of(),List.of(),null,none)).passed());check(o.evaluate(branch(false,List.of(),List.of(),0L,none)).passed());
  check(!o.evaluate(branch(true,List.of("a"),List.of(),1L,all)).passed());check(!o.evaluate(branch(true,List.of("a"),List.of("b"),0L,all)).passed());check(!o.evaluate(branch(false,List.of(),List.of(),1L,none)).passed());check(!o.evaluate(branch(false,List.of("a"),List.of(),null,none)).passed());check(!o.evaluate(branch(true,List.of("a"),List.of("b"),1L,none)).passed());reject(()->o.evaluate(branch(true,List.of("a"),List.of("b"),1L,Map.of("a",List.of("a")))));
  reject(()->new TransactionResolutionReport.Resolution("writer",ActionId.generated(3),true,"failed",true,true,"",false,""));reject(()->new TransactionResolutionReport.Resolution("writer",ActionId.generated(3),false,"",false,false,"",false,""));reject(()->new TransactionResolutionReport.Resolution("writer",ActionId.generated(3),true,"",true,true,"",true,""));reject(()->new TransactionResolutionReport(List.of(receipt(true),receipt(false)),List.of()));
  var bad=new Evidence(List.of(),Map.of("a",log(P,List.of("a"),false,ReadIsolation.READ_COMMITTED),"b",log(Q,List.of("b"),true,ReadIsolation.READ_COMMITTED),"offset",offset(1L)),Optional.of(new WorkloadObservationBundle(List.of(new TransactionResolutionReport(List.of(receipt(true)),List.of()),readReport(all)))));reject(()->o.evaluate(bad));
 }
 static StateSnapshot topology(long n,int broker){return new StateSnapshot(new StateQuery.Topology(Set.of(),Set.of("g")),new StateAnswer.Present(new StateValue.TopologyValue(List.of(0,1),List.of(),List.of(new StateValue.GroupCoordinator("g",broker)))),OptionalLong.of(n),ConsistencyGuarantee.AT_LEAST_FRONTIER,"test");}
 static ScenarioEvent.RequestObserved group(long n,int broker,String group){return new ScenarioEvent.RequestObserved(e(n),n,Instant.EPOCH,r(n),KafkaApiKey.of(28),(short)3,broker,List.of(),false,Optional.empty(),Optional.empty(),Optional.of(new GroupMember(group,Optional.of("member"),Optional.empty(),OptionalInt.of(1))),OptionalInt.empty(),false,Optional.of(new ConnectionId("c")),Optional.empty());}
 static void groupMove(){var o=new GroupMoveTriggerOracle("g",28,"before","after",RULE);var f=new ScenarioEvent.FaultApplied(e(2),2,Instant.EPOCH,RULE,r(1),RequestPhase.BEFORE_APPLY,"apply-mutation",Optional.of(e(1)));var w=Map.of("before",topology(0,0),"after",topology(2,1));check(o.evaluate(new Evidence(List.of(group(1,0,"g"),f),w,Optional.empty())).passed());check(!o.evaluate(new Evidence(List.of(group(1,1,"g"),f),w,Optional.empty())).passed());check(!o.evaluate(new Evidence(List.of(group(1,0,"other"),f),w,Optional.empty())).passed());check(!o.evaluate(new Evidence(List.of(group(1,0,"g"),f),Map.of("before",topology(0,0),"after",topology(2,0)),Optional.empty())).passed());reject(()->o.evaluate(new Evidence(List.of(f),w,Optional.empty())));}
 static StateSnapshot extent(long n){return new StateSnapshot(new StateQuery.PartitionOffsets(Set.of(P)),new StateAnswer.Present(new StateValue.PartitionOffsetsValue(Map.of(P,new StateValue.PartitionOffset(0,1,OptionalLong.empty())))),OptionalLong.of(n),ConsistencyGuarantee.AT_LEAST_FRONTIER,"test");}
 static ScenarioEvent.RequestObserved produce(int acks,int broker,int version,boolean truncated){return new ScenarioEvent.RequestObserved(e(1),1,Instant.EPOCH,r(1),KafkaApiKey.of(0),(short)version,broker,List.of(REF),truncated,Optional.empty(),Optional.empty(),Optional.empty(),OptionalInt.empty(),false,Optional.of(new ConnectionId("c")),OptionalInt.of(acks),Optional.empty());}
 static ScenarioEvent.ResponseWritten response(int code){return new ScenarioEvent.ResponseWritten(e(2),2,Instant.EPOCH,r(1),Optional.empty(),Optional.of(new ResponseErrors(Optional.empty(),List.of(new ResponseErrors.EntityError(new ResponseErrors.Entity.Partition(REF),KafkaErrorCode.of(code))),false)),OptionalInt.empty(),Optional.of(e(1)));}
 static Evidence ack(List<ScenarioEvent> trace,OptionalInt error,String transport,boolean sent){return new Evidence(trace,Map.of("before",extent(0),"after",extent(trace.size())),Optional.of(new WireAcksReport(List.of(new WireAcksReport.Receipt("wire",ActionId.generated(2),sent,error,transport)))));}
 static void acknowledgments(){var o=new WireAcksOracle("wire",ActionRef.generated(2),"before","after",P,0,7,1,false);var zero=new WireAcksOracle("wire",ActionRef.generated(2),"before","after",P,0,7,0,false);var unavailable=new WireAcksOracle("wire",ActionRef.generated(2),"before","after",P,0,7,1,true);
  check(o.evaluate(ack(List.of(produce(1,0,7,false),response(0)),OptionalInt.of(0),"",true)).passed());check(!o.evaluate(ack(List.of(produce(-1,0,7,false),response(0)),OptionalInt.of(0),"",true)).passed());check(!o.evaluate(ack(List.of(produce(1,1,7,false),response(0)),OptionalInt.of(0),"",true)).passed());check(!o.evaluate(ack(List.of(produce(1,0,7,false),response(6)),OptionalInt.of(0),"",true)).passed());check(!o.evaluate(ack(List.of(produce(1,0,7,false)),OptionalInt.of(0),"",true)).passed());reject(()->o.evaluate(ack(List.of(produce(1,0,7,true),response(0)),OptionalInt.of(0),"",true)));
  check(zero.evaluate(ack(List.of(produce(0,0,7,false)),OptionalInt.empty(),"",true)).passed());check(!zero.evaluate(ack(List.of(produce(0,0,7,false),response(0)),OptionalInt.empty(),"",true)).passed());check(!zero.evaluate(ack(List.of(produce(0,0,7,false)),OptionalInt.of(0),"",true)).passed());check(unavailable.evaluate(ack(List.of(),OptionalInt.empty(),"EOF",true)).passed());check(unavailable.evaluate(ack(List.of(),OptionalInt.of(7),"",true)).passed());check(!unavailable.evaluate(ack(List.of(),OptionalInt.of(0),"",true)).passed());check(!unavailable.evaluate(ack(List.of(produce(1,0,7,false)),OptionalInt.empty(),"EOF",true)).passed());reject(()->new WireAcksReport.Receipt("wire",ActionId.generated(1),false,OptionalInt.of(0),""));}
 static void lifecycle(){var original=Actor.transactionalProducer("writer","txn");var repl=Actor.transactionalProducer("replacement","txn");var resolve=new ResolveTransaction("writer",Optional.empty(),0,0,1000,false,1000);var settle=new SettleTransaction("writer",ActionRef.generated(3));var retry=new RecoverTransaction("replacement","writer",ActionRef.generated(3),Optional.of(new ActorWorkload.Record(new Fixed(0),"replacement")),"",1000);var prefix=List.<Action>of(new Open("writer"),new BeginTransaction("writer"),resolve,settle,new Close("writer"),retry);check(new PlanBuilder().operations(prefix).build("t",List.of(original,repl)).operations().size()==6);reject(()->new PlanBuilder().operations(List.of(new Open("writer"),new BeginTransaction("writer"),resolve,new Close("writer"),retry)).build("t",List.of(original,repl)));reject(()->new PlanBuilder().operations(prefix).build("t",List.of(original,Actor.transactionalProducer("replacement","other"))));reject(()->new PlanBuilder().operations(List.of(new Open("writer"),new BeginTransaction("writer"),resolve,new SettleTransaction("writer",ActionRef.generated(2)),new Close("writer"),retry)).build("t",List.of(original,repl)));reject(()->new ResolveTransaction("writer",Optional.empty(),1000,0,1000,false,1000));reject(()->new WireAcksProduce("wire",0,7,0,"x",true,1000));reject(()->new PlanBuilder().operations(List.of(new Open("wire"),new WireAcksProduce("wire",0,7,1,"x",false,1000),new Close("wire"))).build("t",List.of(Actor.wire("wire"))));}
 static StateSnapshot txn(String state,OptionalLong start,List<TopicPartition> partitions){return new StateSnapshot(new StateQuery.TransactionState("txn"),new StateAnswer.Present(new StateValue.TransactionStateValue("txn",true,state,1,0,60000,start,partitions)),OptionalLong.empty(),ConsistencyGuarantee.UNORDERED,"test");}
 static void closure(){var o=new StateInvariantOracle("closed",List.of(new StateInvariant.TransactionResolved("closed","txn",StateInvariant.TransactionResolution.ABORTED)));check(o.evaluate(new Evidence(List.of(),Map.of("closed",txn("Empty",OptionalLong.empty(),List.of())),Optional.empty())).passed());check(o.evaluate(new Evidence(List.of(),Map.of("closed",txn("CompleteAbort",OptionalLong.empty(),List.of())),Optional.empty())).passed());check(!o.evaluate(new Evidence(List.of(),Map.of("closed",txn("Ongoing",OptionalLong.of(1),List.of(P))),Optional.empty())).passed());check(!o.evaluate(new Evidence(List.of(),Map.of("closed",txn("CompleteAbort",OptionalLong.of(1),List.of())),Optional.empty())).passed());}
 static ScenarioEvent.RequestObserved produceAt(long n){return new ScenarioEvent.RequestObserved(e(n),n,Instant.EPOCH,r(n),KafkaApiKey.of(0),(short)7,0,List.of(REF),false,Optional.empty(),Optional.empty(),Optional.empty(),OptionalInt.empty(),false,Optional.of(new ConnectionId("c"+n)),OptionalInt.of(1),Optional.empty());}
 static ScenarioEvent.ResponseWritten answerAt(long n,int code){return new ScenarioEvent.ResponseWritten(e(n),n,Instant.EPOCH,r(n-1),Optional.empty(),Optional.of(new ResponseErrors(Optional.empty(),List.of(new ResponseErrors.EntityError(new ResponseErrors.Entity.Partition(REF),KafkaErrorCode.of(code))),false)),OptionalInt.empty(),Optional.of(e(n-1)));}
 @org.junit.jupiter.api.Test void aRecoveredProduceMayFollowDefiniteNoLeaderRefusalsOnly(){
  var o=new WireAcksOracle("wire",ActionRef.generated(2),"before","after",P,0,7,1,false);
  check(o.evaluate(ack(List.of(produceAt(1),answerAt(2,6),produceAt(3),answerAt(4,5),produceAt(5),answerAt(6,0)),OptionalInt.of(0),"",true)).passed());
  check(!o.evaluate(ack(List.of(produceAt(1),answerAt(2,7),produceAt(3),answerAt(4,0)),OptionalInt.of(0),"",true)).passed());
  check(!o.evaluate(ack(List.of(produceAt(1),produceAt(3),answerAt(4,0)),OptionalInt.of(0),"",true)).passed());
  check(!o.evaluate(ack(List.of(produceAt(1),answerAt(2,0),produceAt(3),answerAt(4,0)),OptionalInt.of(0),"",true)).passed());
  check(!o.evaluate(ack(List.of(produceAt(1),answerAt(2,6)),OptionalInt.of(0),"",true)).passed());
 }
 static ScenarioEvent.RequestObserved produceAtBroker(long n,int broker){return new ScenarioEvent.RequestObserved(e(n),n,Instant.EPOCH,r(n),KafkaApiKey.of(0),(short)7,broker,List.of(REF),false,Optional.empty(),Optional.empty(),Optional.empty(),OptionalInt.empty(),false,Optional.of(new ConnectionId("c"+n)),OptionalInt.of(1),Optional.empty());}
 @org.junit.jupiter.api.Test void aNoLeaderRefusalMayComeFromAnotherBrokerThanTheAdmittedWrite(){
  var o=new WireAcksOracle("wire",ActionRef.generated(2),"before","after",P,0,7,1,false);
  check(o.evaluate(ack(List.of(produceAtBroker(1,1),answerAt(2,6),produceAt(3),answerAt(4,0)),OptionalInt.of(0),"",true)).passed());
  check(!o.evaluate(ack(List.of(produceAt(1),answerAt(2,6),produceAtBroker(3,1),answerAt(4,0)),OptionalInt.of(0),"",true)).passed());
 }
 @org.junit.jupiter.api.Test void resolutionBranches(){branches();}
 @org.junit.jupiter.api.Test void scopedMoveEvidence(){groupMove();}
 @org.junit.jupiter.api.Test void actualAcknowledgmentModes(){acknowledgments();}
 /**
  * The absence of a response to an acks=0 write does not depend on how long a visibility wait lasted: the oracle searches the whole trace
  * for an answer to the request, not only the window between its two witnesses. A response recorded after the later witness (a delayed
  * illegal answer) still fails, and the same witnesses without it pass, so the test cannot pass vacuously. An acknowledged write whose
  * answer lands after the later witness is not accepted as acknowledged inside the window.
  */
 @org.junit.jupiter.api.Test void aResponseToAnAcksZeroWriteIsRefusedWhereverItIsRecordedRelativeToTheWitnessWindow(){
  var zero=new WireAcksOracle("wire",ActionRef.generated(2),"before","after",P,0,7,0,false);var acked=new WireAcksOracle("wire",ActionRef.generated(2),"before","after",P,0,7,1,false);
  var witnesses=Map.<String,StateSnapshot>of("before",extent(0),"after",extent(1));
  var noReply=new WireAcksReport(List.of(new WireAcksReport.Receipt("wire",ActionId.generated(2),true,OptionalInt.empty(),"")));
  var okReply=new WireAcksReport(List.of(new WireAcksReport.Receipt("wire",ActionId.generated(2),true,OptionalInt.of(0),"")));
  check(zero.evaluate(new Evidence(List.of(produce(0,0,7,false)),witnesses,Optional.of(noReply))).passed());
  check(!zero.evaluate(new Evidence(List.of(produce(0,0,7,false),response(0)),witnesses,Optional.of(noReply))).passed());
  check(acked.evaluate(new Evidence(List.of(produce(1,0,7,false),response(0)),Map.of("before",extent(0),"after",extent(2)),Optional.of(okReply))).passed());
  check(!acked.evaluate(new Evidence(List.of(produce(1,0,7,false),response(0)),witnesses,Optional.of(okReply))).passed());
 }
 @org.junit.jupiter.api.Test void lifecycleRefusals(){lifecycle();}
 @org.junit.jupiter.api.Test void independentAbortClosure(){closure();}
}
