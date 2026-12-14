// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package studio.goodlabs.kafka.kestrel.domain.scenario;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActionAnswerOracle;

import java.time.Duration;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.assertion.*;
import studio.goodlabs.kafka.kestrel.domain.cluster.*;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.kafka.*;
import studio.goodlabs.kafka.kestrel.domain.fault.*;
import studio.goodlabs.kafka.kestrel.domain.state.*;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;

/** Reconnect and handoff cases with explicit checkpoints, original client policies and independent evidence. */
final class RecoveryContinuationCatalogue {
    static final String RETENTION="consumer.group-retention-disconnected", RESTART="produce.graceful-leader-restart", FETCH_MOVE="fetch.triggered-leader-move", REPLICAS="produce.replica-shortfall-before-apply";
    static final List<String> IDS=List.of(RETENTION,RESTART,FETCH_MOVE,REPLICAS);
    private static final Fragment.Parameter TOPIC=Fragment.Parameter.string("topic","[A-Za-z][A-Za-z0-9_-]{0,63}",Optional.of("orders"));
    private final String topic;
    private final TopicPartition p;
    private final PlanBuilder plan=new PlanBuilder();
    private final List<Step> steps=new ArrayList<>();
    private final List<Assertion> assertions=new ArrayList<>();
    private RecoveryContinuationCatalogue(String topic){this.topic=topic;p=new TopicPartition(topic,0);}
    static Catalogue.Entry instantiate(String id,Map<String,String> args){
        var params=List.of(TOPIC);var b=Fragment.binding(params,args);String topic=b.apply("${topic}");
        return new RecoveryContinuationCatalogue(topic).build(id,params,Map.of("topic",topic));
    }
    private Catalogue.Entry build(String id,List<Fragment.Parameter> params,Map<String,String> bound){
        var actors=new ArrayList<Actor>();if(!id.equals(REPLICAS))actors.add(Actor.producer("writer",1));String description;
        if(id.equals(RETENTION)) {
            String resetting=topic+"-reset",strict=topic+"-strict";
            steps.add(new Step.StartWorkload());plan.operation(new Open("writer"));
            for(int i=0;i<10;i++)write("r"+i);
            plan.operation(new Close("writer"));
            for(var group:List.of(resetting,strict)){
                String actor=group.equals(resetting)?"seed-reset":"seed-strict";
                actors.add(Actor.manualGroupConsumer(actor,group));plan.operation(new OpenGroupConsumer(actor,ResetPolicy.EARLIEST));
                plan.operation(new PollRecords(actor,4,60000)).expecting(Expect.deliveredPrefix(range(0,4)));plan.operation(new CommitRecord(actor,0,3,60000));plan.operation(new Close(actor));
                at(actor,false,committed(actor,group));
                assertions.add(new StateInvariantOracle("disconnected commit of "+actor,List.of(new StateInvariant.CommittedOffset(actor,p,Comparison.EXACTLY,4))));
            }
            at("retention",false,new Step.Mutate(new ClusterMutation.AdvanceLogStart(p,7)),offsets("retained"));
            actors.add(Actor.manualGroupConsumer("reader-reset",resetting));actors.add(Actor.manualGroupConsumer("reader-strict",strict));
            plan.operation(new OpenGroupConsumer("reader-reset",ResetPolicy.EARLIEST));plan.operation(new PollRecords("reader-reset",3,60000)).expecting(Expect.delivered(range(7,10)));
            plan.operation(new OpenGroupConsumer("reader-strict",ResetPolicy.NONE));plan.operation(new PollRecords("reader-strict",0,true,true,60000)).expecting(Expect.pollError(1));
            plan.operation(new NativeListOffset("reader-reset",0,-2,20000)).expecting(Expect.listOffset(7));plan.operation(new NativeListOffset("reader-reset",0,-1,20000)).expecting(Expect.listOffset(10));
            plan.operation(new Close("reader-strict"));plan.operation(new Close("reader-reset"));
            at("observed",false,offsets("observed"),committed("reset-terminal",resetting),committed("strict-terminal",strict));
            assertions.add(new PartitionResponseWindowOracle(KafkaApiKey.of(1),p,"retained","observed",OptionalInt.empty(),1,1));
            assertions.add(new StateInvariantOracle("no proxy rewrite of committed positions",List.of(new StateInvariant.CommittedOffset("reset-terminal",p,Comparison.EXACTLY,4),new StateInvariant.CommittedOffset("strict-terminal",p,Comparison.EXACTLY,4),new StateInvariant.EndOffset("observed",p,Comparison.EXACTLY,10))));
            description="Two native group clients commit the actual fourth consumed record and disconnect before retention. A resetting replacement reads exactly offsets 7–9; a strict replacement receives OFFSET_OUT_OF_RANGE, independently attributed to a backend Fetch. The same resetting client queries earliest and latest using native ListOffsets.";
        } else if(id.equals(RESTART)) {
            actors.add(Actor.subscribedConsumer("reader"));steps.add(new Step.Mutate(new ClusterMutation.MoveLeader(p,new BrokerId(1))));steps.add(new Step.StartWorkload());plan.operation(new Open("writer"));plan.operation(new Open("reader"));
            write("before");plan.operation(new PollRecords("reader",1,45000)).expecting(Expect.delivered(List.of(ActionAnswers.at(0,0,"before"))));
            at("handoff",true,connections("old-live"),offsets("handoff"),new Step.Mutate(new ClusterMutation.MoveLeader(p,new BrokerId(0)),Step.MutationTiming.DURING_WORKLOAD),new Step.Mutate(new ClusterMutation.SetBrokerAvailability(new BrokerId(1),BrokerAvailability.UNAVAILABLE),Step.MutationTiming.DURING_WORKLOAD),connections("old-down"));
            plan.operation(new ProduceAttempt("writer",new ActorWorkload.Record(new Fixed(0),"via-new-leader"),15000,60000)).expecting(Expect.outcome(ActionAnswerOracle.AttemptOutcome.SUCCESS,Set.of()));plan.operation(new PollNative("reader",PollMode.CONTAINS_VALUE,"via-new-leader",true,60000)).expecting(Expect.pollContains("via-new-leader"));
            at("return",true,offsets("moved"),new Step.Mutate(new ClusterMutation.SetBrokerAvailability(new BrokerId(1),BrokerAvailability.AVAILABLE),Step.MutationTiming.DURING_WORKLOAD),offsets("restored"));
            plan.operation(new ProduceAttempt("writer",new ActorWorkload.Record(new Fixed(0),"after-old-returned"),15000,60000)).expecting(Expect.outcome(ActionAnswerOracle.AttemptOutcome.SUCCESS,Set.of()));
            plan.operation(new Close("reader"));plan.operation(new Close("writer"));at("done",false,offsets("done"));
            assertions.add(new StateInvariantOracle("live old leader sockets close on outage",List.of(new StateInvariant.OpenConnections("old-live",1,Comparison.AT_LEAST,1),new StateInvariant.OpenConnections("old-down",1,Comparison.EXACTLY,0))));
            assertions.add(new PartitionResponseWindowOracle(KafkaApiKey.of(0),p,"handoff","moved",OptionalInt.of(0),0,1));
            assertions.add(new PartitionTrafficOracle(KafkaApiKey.of(0),p,"restored","done",1,Integer.MAX_VALUE,OptionalInt.of(0),false,Set.of()));
            description="A live native producer/subscriber survives a graceful handoff and old leader outage. Independent connection witnesses prove old sockets closed, the successor returns a successful Produce, and all Produce requests after restoring the old broker stay on the successor.";
        } else if(id.equals(FETCH_MOVE)) {
            actors.add(Actor.subscribedConsumer("prime-reader"));actors.add(Actor.subscribedConsumer("fresh-reader"));actors.add(Actor.wire("stale"));
            steps.add(new Step.Mutate(new ClusterMutation.MoveLeader(p,new BrokerId(0))));steps.add(new Step.StartWorkload());plan.operation(new Open("writer"));write("prime");write("after-move");plan.operation(new Close("writer"));
            at("seeded",false,offsets("seeded"));plan.operation(new Open("prime-reader"));plan.operation(new PollNative("prime-reader",PollMode.NONEMPTY,"",false,45000)).expecting(Expect.pollNonEmpty());plan.operation(new Close("prime-reader"));
            plan.operation(new Open("stale"));plan.operation(new WireConnect("stale",0,20000));
            var move=new RuleId("fetch-moves-leader");
            at("armed",false,offsets("armed"),topology("old"),new Step.Inject(new FaultRule(move,RequestSelector.of(KafkaApiKey.of(1),topic,0,new Occurrence(1,OccurrenceScope.CLUSTER)).onBroker(0),RequestPhase.BEFORE_APPLY,new RuleAction.ApplyMutation(new ClusterMutation.MoveLeader(p,new BrokerId(1))))));
            // The counted mutation happens after the native Fetch is handled, before the triggering response is written. The priming subscriber is closed, so the trigger is explicit.
            plan.operation(new WirePartitionRead("stale",0,PartitionReadOperation.FETCH,16,-1,30000)).expecting(Expect.wireError(ActorWireReport.Kind.PARTITION_READ,0));
            steps.add(new Step.AwaitFaultApplied(move,Duration.ofSeconds(30)));
            at("moved",false,topology("new"),offsets("moved"));
            plan.operation(new WirePartitionRead("stale",0,PartitionReadOperation.FETCH,16,-1,30000)).expecting(Expect.wireError(ActorWireReport.Kind.PARTITION_READ,6));plan.operation(new Close("stale"));
            plan.operation(new Open("fresh-reader"));plan.operation(new PollNative("fresh-reader",PollMode.NONEMPTY,"",false,45000)).expecting(Expect.pollNonEmpty());plan.operation(new Close("fresh-reader"));at("finished",false,offsets("finished"));
            assertions.add(new FaultAppliedAssertion(move,1));
            assertions.add(new StateInvariantOracle("observed old and new leader",List.of(new StateInvariant.LeaderIs("old",p,0),new StateInvariant.LeaderIs("new",p,1))));
            assertions.add(new PartitionResponseWindowOracle(KafkaApiKey.of(1),p,"seeded","armed",OptionalInt.of(0),0,1));
            assertions.add(new PartitionResponseWindowOracle(KafkaApiKey.of(1),p,"armed","moved",OptionalInt.of(0),0,1));
            assertions.add(new PartitionResponseWindowOracle(KafkaApiKey.of(1),p,"moved","finished",OptionalInt.of(0),6,1));
            assertions.add(new PartitionResponseWindowOracle(KafkaApiKey.of(1),p,"moved","finished",OptionalInt.of(1),0,1));
            description="A native subscriber primes the old route and closes before arming a single counted Fetch-triggered leader move. The retained old-route connection sends exact topic-ID Fetch v16, waits for mutation completion and receives NOT_LEADER_OR_FOLLOWER. A fresh native subscriber reads successfully on the new route; independent trace and topology prove the ordered transition.";
        } else if(id.equals(REPLICAS)) {
            actors.add(Actor.wire("raw"));
            actors.add(new Actor("native",Role.IDEMPOTENT_PRODUCER,"",false,1,"","",0,"",0,0,Optional.empty(),200));
            steps.add(new Step.Mutate(new ClusterMutation.MoveLeader(p,new BrokerId(0)))); steps.add(new Step.StartWorkload());
            plan.operation(new Open("raw"));plan.operation(new WireConnect("raw",0,20000));
            var raw=new RuleId("raw-replica-shortfall");var nativeRule=new RuleId("native-replica-shortfall");
            at("raw-fault",false,new Step.Inject(new FaultRule(raw,RequestSelector.of(KafkaApiKey.of(0),topic,0,new Occurrence(1,OccurrenceScope.CLUSTER)),RequestPhase.BEFORE_APPLY,new RuleAction.ReturnError(KafkaErrorCode.of(19)))));
            plan.operation(new WireProduce("raw",0,10,"refused",15000)).expecting(Expect.wireError(ActorWireReport.Kind.PRODUCE,19));
            steps.add(new Step.AwaitFaultApplied(raw,Duration.ofSeconds(5)));
            plan.operation(new WireProduce("raw",0,10,"accepted",15000)).expecting(Expect.wireError(ActorWireReport.Kind.PRODUCE,0));plan.operation(new Close("raw"));
            at("native-fault",false,offsets("native-before"),topology("leader-before"),new Step.Inject(new FaultRule(nativeRule,RequestSelector.of(KafkaApiKey.of(0),topic,0,new Occurrence(1,OccurrenceScope.CLUSTER,2)),RequestPhase.BEFORE_APPLY,new RuleAction.ReturnError(KafkaErrorCode.of(19)))));
            plan.operation(new Open("native"));plan.operation(new ProduceAttempt("native",new ActorWorkload.Record(new Fixed(0),"client"),60000,0)).expecting(Expect.outcome(ActionAnswerOracle.AttemptOutcome.SUCCESS,Set.of()));
            steps.add(new Step.AwaitFaultApplied(nativeRule,Duration.ofSeconds(60)));
            at("native-done",false,offsets("native-after"),topology("leader-after"));plan.operation(new Close("native"));
            at("log",false,new Step.Witness("durable",new StateRequest(new StateQuery.LogRead(p,32,ReadIsolation.READ_UNCOMMITTED),ConsistencyGuarantee.UNORDERED),Step.WitnessTiming.WHEN_REACHED));
            plan.operation(new ReadValuesWindow(0,ReadIsolation.READ_UNCOMMITTED,30000,"durable",topic)).expecting(Expect.agreesWithLog(ReadIsolation.READ_UNCOMMITTED,topic,0,"durable"));
            assertions.add(new FaultAppliedAssertion(raw,1));assertions.add(new FaultAppliedAssertion(nativeRule,2));
            assertions.add(new StateInvariantOracle("unchanged leader and one durable raw record",List.of(new StateInvariant.EndOffset("native-before",p,Comparison.EXACTLY,1),new StateInvariant.LeaderIs("leader-before",p,0),new StateInvariant.LeaderIs("leader-after",p,0))));
            assertions.add(new PartitionTrafficOracle(KafkaApiKey.of(0),p,"native-before","native-after",3,8,OptionalInt.of(0),true,Set.of()));
            assertions.add(new PartitionResponseWindowOracle(KafkaApiKey.of(0),p,"native-before","native-after",OptionalInt.of(0),19,2,2));
            assertions.add(new PartitionResponseWindowOracle(KafkaApiKey.of(0),p,"native-before","native-after",OptionalInt.of(0),0,1));
            assertions.add(new CountOracle(KafkaApiKey.of(3),CountOracle.Target.REQUESTS,Comparison.AT_MOST,12,"native-before","native-after"));
            assertions.add(new LogValuesOracle("durable",p,List.of("accepted","client"),Set.of()));
            description="Exact Produce v10 relays NOT_ENOUGH_REPLICAS before apply and accepts the next record on the same socket. A native idempotent producer with a 200 ms metadata minimum age rides out exactly two refusals in 3–8 Produce requests, all on the unchanged leader, with at most 12 Metadata requests and exactly the accepted records durable.";
        } else throw new IllegalArgumentException("unknown recovery continuation recipe");
        steps.add(new Step.AwaitWorkload());
        var compiled=plan.assertions(topic);compiled.reads().ifPresent(assertions::add);
        compiled.wire().ifPresent(assertions::add);
        compiled.answers().ifPresent(assertions::add);
        var scenario=new Scenario(id,new ClusterSpecification(2,List.of(new TopicSpec(topic,1)),KafkaTarget.of(3,7)),Set.of(),steps,assertions,Duration.ofMinutes(7));
        return new Catalogue.Entry(id,"1",description,scenario,params,bound,topic,"",List.of(description),Optional.of(plan.build(topic,actors)));
    }
    private List<ActionAnswerOracle.DeliveredRecord> range(int start,int end){return ActionAnswers.run(0,start,end,i->"r"+i);}
    private void write(String value){plan.operation(new Produce("writer",List.of(new ActorWorkload.Record(new Fixed(0),value))));}
    private void at(String n,boolean live,Step... inside){plan.operation(new Checkpoint(n));steps.add(new Step.AwaitWorkloadCheckpoint(n,live?Step.CheckpointMode.LIVE_CONTROL_LANE:Step.CheckpointMode.QUIESCENT));steps.addAll(List.of(inside));steps.add(new Step.ResumeWorkload(n));}
    private Step.Witness offsets(String n){return witness(n,new StateQuery.PartitionOffsets(Set.of(p)));}
    private Step.Witness committed(String n,String group){return witness(n,new StateQuery.CommittedOffsets(group,Set.of(p)));}
    private Step.Witness topology(String n){return witness(n,new StateQuery.Topology(Set.of(topic),Set.of()));}
    private Step.Witness connections(String n){return witness(n,new StateQuery.ConnectionStats(Set.of(1)));}
    private Step.Witness witness(String n,StateQuery query){return new Step.Witness(n,new StateRequest(query,ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED);}
}
