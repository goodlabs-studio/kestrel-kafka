// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import java.time.Duration;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.assertion.*;
import studio.goodlabs.kafka.kestrel.domain.cluster.*;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.fault.*;
import studio.goodlabs.kafka.kestrel.domain.kafka.*;
import studio.goodlabs.kafka.kestrel.domain.state.*;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;
/** Actual outstanding client operations, with distinct control-lane and data-plane lifetimes. */
final class OutstandingRequestCatalogue {
    static final String JOIN="consumer.late-join-after-removal", HEARTBEAT="consumer.retired-generation-late-heartbeat", RAW="produce.inflight-backend-disconnect";
    static final List<String> IDS=List.of(JOIN,HEARTBEAT,RAW);
    private static final Fragment.Parameter TOPIC=Fragment.Parameter.string("topic","[A-Za-z][A-Za-z0-9_-]{0,63}",Optional.of("orders"));
    private final String topic,group;private final TopicPartition partition;
    private final WireExpectations wire=new WireExpectations();private final ActionAnswers answers=new ActionAnswers();private final List<Actor> actors=new ArrayList<>();private final List<Action> actions=new ArrayList<>();private final List<Step> steps=new ArrayList<>();private final List<Assertion> assertions=new ArrayList<>();
    private final ReadExpectations reads=new ReadExpectations();
    private OutstandingRequestCatalogue(String topic){this.topic=topic;group=topic+"-group";partition=new TopicPartition(topic,0);}
    static Catalogue.Entry instantiate(String id,Map<String,String> args){var c=new OutstandingRequestCatalogue(Fragment.binding(List.of(TOPIC),args).apply("${topic}"));return id.equals(RAW)?c.raw():c.member(id);}
    private Catalogue.Entry member(String id){
        boolean replacement=id.equals(HEARTBEAT);var rule=new RuleId("held-member");int api=replacement?12:11;
        actors.add(Actor.classicGroupWire("old",group));actors.add(Actor.classicGroupWire("other",group));
        steps.add(new Step.PlaceGroupCoordinator(group,0));steps.add(new Step.StartWorkload());actions.add(new Open("old"));actions.add(new Open("other"));
        at("route",false,topology("route"));discover("old");discover("other");join("old");
        // Establish the old generation through the actual successful SyncGroup and independent state before arming.
        at("initial",false,members("initial"),new Step.Inject(new FaultRule(rule,new RequestSelector(KafkaApiKey.of(api),Optional.empty(),Optional.empty(),new Occurrence(1,OccurrenceScope.CLUSTER)),RequestPhase.BEFORE_SEND,new RuleAction.WithholdResponse())));
        int held=request("old",replacement?MemberOperation.HEARTBEAT:MemberOperation.JOIN,"old",replacement?"old":"",0,true,20000);
        at("held",true,new Step.AwaitHold(rule,Optional.of(Duration.ofSeconds(20))),members("held"));
        int leave=request("other",MemberOperation.LEAVE,"old","",0,false,20000);
        at("removed",true,members("removed"));
        String release="removed";
        if(replacement){join("other");at("replacement",true,members("replacement"));release="replacement";}
        at("release",true,new Step.ReleaseHold(rule));actions.add(new AwaitMemberRequest("old",ActionRef.generated(held)));
        at("late",false,members("late"));
        assertions.add(new HeldMemberResponseOracle(group,rule,"old",ActionRef.generated(held),api,"other",ActionRef.generated(leave),"initial","held","removed",release,"late",replacement));
        // The late response has actually reached the client. Exercise the stale identity, including the replacement generation.
        int stale=request("old",MemberOperation.HEARTBEAT,"old","old",25,false,20000);
        at("stale",false,members("stale"));assertions.add(new MemberRequestOracle(group,"old",ActionRef.generated(stale),12,25,"late","stale","initial",replacement?"initial":"held",""));
        if(replacement){
            int atNew=request("old",MemberOperation.HEARTBEAT,"old","other",25,false,20000);at("stale-new",false,members("stale-new"));assertions.add(new MemberRequestOracle(group,"old",ActionRef.generated(atNew),12,25,"stale","stale-new","initial","replacement",""));
            int live=request("other",MemberOperation.HEARTBEAT,"other","other",0,false,20000);at("final",false,members("final"));assertions.add(new MemberRequestOracle(group,"other",ActionRef.generated(live),12,0,"stale-new","final","replacement","replacement",""));
            assertions.add(StateFacts.members(group,"stale",1,"replacement",StateInvariant.MembershipRelation.SAME,""));assertions.add(StateFacts.members(group,"stale-new",1,"replacement",StateInvariant.MembershipRelation.SAME,""));assertions.add(StateFacts.members(group,"final",1,"replacement",StateInvariant.MembershipRelation.SAME,""));
        }else{
            int retry=request("other",MemberOperation.JOIN,"old","",25,false,20000);at("retired",false,members("retired"));assertions.add(new MemberRequestOracle(group,"other",ActionRef.generated(retry),11,25,"stale","retired","initial","",""));
            assertions.add(StateFacts.members(group,"stale",0,"",StateInvariant.MembershipRelation.ANY,""));assertions.add(StateFacts.members(group,"retired",0,"",StateInvariant.MembershipRelation.ANY,""));
            join("other");at("final",false,members("final"));assertions.add(StateFacts.members(group,"final",1,"initial",StateInvariant.MembershipRelation.DISJOINT,""));
        }
        actions.add(new Close("other"));actions.add(new Close("old"));steps.add(new Step.AwaitWorkload());
        assertions.add(StateFacts.members(group,"initial",1,"",StateInvariant.MembershipRelation.ANY,"route"));
        return entry(id,replacement?"A genuine Heartbeat success is retained across departure and admission of a different member at a later generation; the old identity fails at both generations and the live identity still works.":"A genuine rejoin success is retained across the member's departure on another connection; the retired identity cannot heartbeat or rejoin, and a new member can join.",2,90);
    }
    private Catalogue.Entry raw(){
        actors.add(Actor.producer("writer",1));steps.add(new Step.StartWorkload());actions.add(new OpenRawProducer("writer"));actions.add(new Produce("writer",List.of(record("prime")),20000));
        var rule=new RuleId("disconnect");at("arm",false,offset("before"),new Step.Inject(new FaultRule(rule,RequestSelector.of(KafkaApiKey.of(0),topic,0,new Occurrence(1,OccurrenceScope.CLUSTER)),RequestPhase.BEFORE_APPLY,new RuleAction.DisconnectConnection())));
        actions.add(new StartRawProduce("writer",0,"A",2000,5000));int ordinal=actions.size();at("disconnect",true,new Step.AwaitFaultApplied(rule,Duration.ofSeconds(30)));
        actions.add(new AwaitRawProduce("writer",ActionRef.generated(ordinal),10000));at("completed",false,offset("completed"));
        actions.add(new Produce("writer",List.of(record("B")),20000));actions.add(new CheckRawConnection("writer",ActionRef.generated(ordinal)));actions.add(new Close("writer"));at("recovered",false,offset("after"));
        actions.add(new ReadValuesWindow(0,ReadIsolation.READ_UNCOMMITTED,20000,"final-log"));reads.agreesWithLog(ActionRef.generated(actions.size()),ReadIsolation.READ_UNCOMMITTED,"",0,"final-log");at("log",false,new Step.Witness("final-log",StateRequest.unordered(new StateQuery.LogRead(partition,8,ReadIsolation.READ_UNCOMMITTED)),Step.WitnessTiming.WHEN_REACHED));steps.add(new Step.AwaitWorkload());
        assertions.add(new RawDisconnectOracle(rule,"writer",ActionRef.generated(ordinal),partition,"before","completed","after",7,5000));assertions.add(new LogValuesOracle("final-log",partition,List.of("prime","B"),Set.of("A")));
        return entry(RAW,"The primed native producer's outstanding raw Produce completes with REQUEST_TIMED_OUT or a corroborated peer close within five seconds of starting; a successor on a fresh backend connection succeeds, without claiming the ambiguous record's durability.",1,120);
    }
    private int request(String actor,MemberOperation op,String member,String generation,int error,boolean outstanding,int millis){actions.add(new MemberRequest(actor,op,member,generation,outstanding,millis));answers.memberError(ActionRef.generated(actions.size()),error);return actions.size();}
    private void discover(String actor){actions.add(new GroupExchange(actor,GroupOperation.DISCOVER,OptionalLong.empty(),false,20000,"route"));wire.group(ActionRef.generated(actions.size()),0);}
    private void join(String actor){for(var op:List.of(GroupOperation.JOIN_PHASE_ONE,GroupOperation.JOIN,GroupOperation.SYNC)){actions.add(new GroupExchange(actor,op,OptionalLong.empty(),false,20000,""));wire.group(ActionRef.generated(actions.size()),op==GroupOperation.JOIN_PHASE_ONE?79:0);}}
    private static ActorWorkload.Record record(String value){return new ActorWorkload.Record(new Fixed(0),value);}
    private void at(String name,boolean live,Step... body){actions.add(new Checkpoint(name));steps.add(new Step.AwaitWorkloadCheckpoint(name,live?Step.CheckpointMode.LIVE_CONTROL_LANE:Step.CheckpointMode.QUIESCENT));steps.addAll(List.of(body));steps.add(new Step.ResumeWorkload(name));}
    private Step.Witness members(String name){return witness(name,new StateQuery.GroupState(group));}
    private Step.Witness topology(String name){return witness(name,new StateQuery.Topology(Set.of(topic),Set.of(group)));}
    private Step.Witness offset(String name){return witness(name,new StateQuery.PartitionOffsets(Set.of(partition)));}
    private Step.Witness witness(String name,StateQuery query){return new Step.Witness(name,new StateRequest(query,ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED);}
    private Catalogue.Entry entry(String id,String description,int brokers,int seconds){reads.oracle(topic).ifPresent(assertions::add);
wire.oracle().ifPresent(assertions::add);answers.oracle().ifPresent(assertions::add);var scenario=new Scenario(id,new ClusterSpecification(brokers,List.of(new TopicSpec(topic,1)),(id.equals(RAW)?KafkaTarget.of(4,1):KafkaTarget.of(3,7))),Set.of(),steps,assertions,Duration.ofSeconds(seconds));return new Catalogue.Entry(id,"1",description,scenario,List.of(TOPIC),Map.of("topic",topic),topic,id.equals(RAW)?"":group,List.of(description),Optional.of(PlanBuilder.generated(topic,actors,actions)));}
}
