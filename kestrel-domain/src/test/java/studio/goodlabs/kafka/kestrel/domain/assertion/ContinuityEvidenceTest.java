// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;
import java.time.*;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.assertion.*;
import studio.goodlabs.kafka.kestrel.domain.event.*;
import studio.goodlabs.kafka.kestrel.domain.fault.*;
import studio.goodlabs.kafka.kestrel.domain.kafka.*;
import studio.goodlabs.kafka.kestrel.domain.state.*;
import studio.goodlabs.kafka.kestrel.domain.scenario.*;
import studio.goodlabs.kafka.kestrel.domain.cluster.*;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;
class ContinuityEvidenceTest {
 static final TopicPartition P=new TopicPartition("t",0);
 static final String ID="0123456789abcdef0123456789abcdef";
 static final PartitionReference REF=new PartitionReference(new TopicReference.Resolved("t"),0);
 static final RuleId RULE=new RuleId("stale");
 static void check(boolean value){assertTrue(value);}
 static void reject(Runnable r){try{r.run();fail("expected refusal");}catch(IllegalArgumentException | AssertionEvidenceException expected){}}
 static ScenarioEvent.RequestObserved req(long n,int api,int broker,int session,int epoch,int forgotten,String connection,List<PartitionReference> partitions){return new ScenarioEvent.RequestObserved(new EventId("e"+n),n,Instant.EPOCH,new RequestId("r"+n),KafkaApiKey.of(api),(short)(api==1?12:4),broker,partitions,false,Optional.empty(),api==1?Optional.of(new FetchSession(session,epoch,forgotten)):Optional.empty(),Optional.empty(),OptionalInt.empty(),false,Optional.of(new ConnectionId(connection)),Optional.empty());}
 static StateSnapshot state(long n,int broker,int epoch){return new StateSnapshot(new StateQuery.Topology(Set.of("t"),Set.of()),new StateAnswer.Present(new StateValue.TopologyValue(List.of(0,1),List.of(new StateValue.TopicTopology("t",true,ID,1,List.of(new StateValue.PartitionLeader(0,broker,OptionalInt.of(epoch)),new StateValue.PartitionLeader(1,0,OptionalInt.of(0))))),List.of())),OptionalLong.of(n),ConsistencyGuarantee.AT_LEAST_FRONTIER,"test");}
 static ScenarioEvent.ResponseWritten response(long n,long request,int code){return new ScenarioEvent.ResponseWritten(new EventId("e"+n),n,Instant.EPOCH,new RequestId("r"+request),Optional.empty(),Optional.of(new ResponseErrors(Optional.empty(),List.of(new ResponseErrors.EntityError(new ResponseErrors.Entity.Partition(REF),KafkaErrorCode.of(code))),false)),OptionalInt.empty(),Optional.of(new EventId("e"+request)));}
 @Test void forgotten(){
  var o=new FetchForgottenOracle(P,0,"before","after",1);
  var a=req(1,1,0,0,0,0,"c",List.of(REF));var b=req(2,1,0,7,1,0,"c",List.of());
  for(var c:List.of(req(3,1,0,7,2,1,"c",List.of()),req(3,1,0,8,2,1,"c",List.of()),req(3,1,0,7,2,1,"other",List.of()),req(3,1,0,7,2,0,"c",List.of()))){boolean wanted=c.fetchSession().orElseThrow().sessionId()==7 && c.fetchSession().orElseThrow().forgottenPartitions()==1 && c.connection().equals(b.connection());check(o.evaluate(new Evidence(List.of(a,b,c),Map.of("before",state(2,0,0),"after",state(3,0,0)),Optional.empty())).passed()==wanted);}
  var c=req(3,1,0,7,2,1,"c",List.of());check(FetchSessionEvidence.incrementalOn(List.of(a,b,c),0,2,1,1).isPresent());check(FetchSessionEvidence.incrementalOn(List.of(a,b,c),0,3,1,1).isEmpty());
  check(o.evaluate(new Evidence(List.of(a,b,c,req(4,23,1,0,0,0,"direct",List.of(REF))),Map.of("before",state(2,0,0),"after",state(3,0,0)),Optional.empty())).passed());
 }
 @Test void moved(){
  var o=new FetchSessionMoveOracle(P,0,1,"before","after","through",RULE);
  List<ScenarioEvent> events=new ArrayList<>(List.of(req(1,1,0,7,1,0,"c",List.of(REF)),new ScenarioEvent.RuleArmed(new EventId("e2"),2,Instant.EPOCH,RULE,Optional.empty()),req(3,1,0,7,2,0,"c",List.of()),new ScenarioEvent.FaultApplied(new EventId("e4"),4,Instant.EPOCH,RULE,new RequestId("r3"),RequestPhase.BEFORE_APPLY,"return-error",Optional.of(new EventId("e3"))),response(5,3,6),req(6,1,1,0,0,0,"new",List.of(REF))));
  var witnesses=Map.of("before",state(1,0,0),"after",state(5,1,1),"through",state(6,1,1));check(o.evaluate(new Evidence(events,witnesses,Optional.empty())).passed());
  var bad=new ArrayList<>(events);bad.set(4,response(5,3,0));check(!o.evaluate(new Evidence(bad,witnesses,Optional.empty())).passed());bad=new ArrayList<>(events);bad.set(5,req(6,1,1,0,0,0,"new",List.of()));check(!o.evaluate(new Evidence(bad,witnesses,Optional.empty())).passed());bad=new ArrayList<>(events);bad.set(2,req(3,1,0,8,2,0,"c",List.of()));check(!o.evaluate(new Evidence(bad,witnesses,Optional.empty())).passed());
 }
 @Test void epoch(){
  var o=new LeaderEpochHistoryOracle("wire",P,2,3,"before","after","through",0,2);
  List<ScenarioEvent> events=List.of(req(1,23,0,0,0,0,"c",List.of(REF)),response(2,1,0),req(3,23,0,0,0,0,"direct",List.of(REF)),response(4,3,0));
  var witnesses=Map.of("before",state(0,0,8),"after",state(0,0,9),"through",state(4,0,9));
  var report=new LeaderEpochReport(List.of(new LeaderEpochReport.Capture("wire",2,0,0,8,ID),new LeaderEpochReport.Capture("wire",3,0,0,9,ID)));check(o.evaluate(new Evidence(events,witnesses,Optional.of(report))).passed());
  var wrong=new LeaderEpochReport(List.of(new LeaderEpochReport.Capture("wire",2,0,0,7,ID),new LeaderEpochReport.Capture("wire",3,0,0,8,ID)));check(!o.evaluate(new Evidence(events,witnesses,Optional.of(wrong))).passed());check(!o.evaluate(new Evidence(events.subList(0,2),Map.of("before",state(0,0,8),"after",state(0,0,9),"through",state(2,0,9)),Optional.of(report))).passed());reject(()->o.evaluate(new Evidence(events,witnesses,Optional.empty())));
 }
 @Test void lifecycle(){
  var r=Actor.subscribedConsumer("reader");var open=new OpenSubscription("reader",List.of("a","b"),200,2000,500);var poll=new PollTopicRecords("reader",List.of(new TopicOffsetValue("a",0,0,"a0"),new TopicOffsetValue("b",0,0,"b0")),true,1000);var close=new Close("reader");var plan=new ActorWorkload("a",List.of(r),List.of(open,poll,close));plan.validateTopics(List.of(new TopicSpec("a",1),new TopicSpec("b",1)));reject(()->plan.validateTopics(List.of(new TopicSpec("a",1))));reject(()->new ActorWorkload("a",List.of(r),List.of(new Open("reader"),poll,close)));reject(()->new ActorWorkload("a",List.of(r),List.of(new Open("reader"),new SetFetchPaused("reader",List.of(0),false),close)));
  var wire=Actor.wire("wire");reject(()->new ActorWorkload("a",List.of(wire),List.of(new Open("wire"),new CaptureLeaderEpoch("wire",0,1,1,1000),new Close("wire"))));reject(()->new ActorWorkload("a",List.of(wire),List.of(new Open("wire"),new CaptureLeaderEpoch("wire",0,0,0,1000),new EpochEndOffset("wire",0,2,2,1,1000),new Close("wire"))));
 }
}
