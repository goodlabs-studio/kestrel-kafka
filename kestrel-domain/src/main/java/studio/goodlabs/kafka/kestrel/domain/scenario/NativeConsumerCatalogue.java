// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package studio.goodlabs.kafka.kestrel.domain.scenario;

import studio.goodlabs.kafka.kestrel.domain.assertion.ActionAnswerOracle;
import java.time.Duration;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import studio.goodlabs.kafka.kestrel.domain.assertion.*;
import studio.goodlabs.kafka.kestrel.domain.cluster.*;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.fault.*;
import studio.goodlabs.kafka.kestrel.domain.kafka.*;
import studio.goodlabs.kafka.kestrel.domain.state.*;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;

/** Native subscription, joined polling workers and classic group lifecycle. The driver executes only declared actions. */
final class NativeConsumerCatalogue {
    static final String ALL_PARTITIONS="consumer.subscription-all-partitions", CONCURRENT="consumer.concurrent-produce-poll",
        LIFECYCLE="consumer.native-classic-lifecycle", MOVE="consumer.native-coordinator-move",
        PRODUCER_OUTAGE="produce.native-broker-outage", CONSUMER_OUTAGE="consumer.native-broker-outage", ALL_OUTAGE="produce.native-all-broker-outage";
    static final List<String> IDS=List.of(ALL_PARTITIONS,CONCURRENT,LIFECYCLE,MOVE,PRODUCER_OUTAGE,CONSUMER_OUTAGE,ALL_OUTAGE);
    private static final Fragment.Parameter TOPIC=Fragment.Parameter.string("topic","[A-Za-z][A-Za-z0-9_-]{0,63}",Optional.of("orders"));
    private static final Fragment.Parameter GROUP=Fragment.Parameter.string("group","[A-Za-z][A-Za-z0-9_-]{0,63}",Optional.of("orders-group"));
    private final String topic,group;
    private final TopicPartition p;
    private final List<Action> actions=new ArrayList<>();
    private final List<Step> steps=new ArrayList<>();
    private final List<Assertion> assertions=new ArrayList<>();
    private final ActionAnswers answers=new ActionAnswers();
    private NativeConsumerCatalogue(String topic,String group) {this.topic=topic;this.group=group;p=new TopicPartition(topic,0);}
    static Catalogue.Entry instantiate(String id,Map<String,String> args) {
        var params=Set.of(LIFECYCLE,MOVE).contains(id)?List.of(TOPIC,GROUP):List.of(TOPIC);
        var b=Fragment.binding(params,args);var bound=new TreeMap<String,String>();params.forEach(x->bound.put(x.name(),b.apply("${"+x.name()+"}")));
        return new NativeConsumerCatalogue(bound.get("topic"),bound.getOrDefault("group","")).build(id,params,bound);
    }
    private Catalogue.Entry build(String id,List<Fragment.Parameter> params,Map<String,String> bound) {
        boolean grouped=!group.isEmpty(), multi=id.equals(ALL_PARTITIONS); int partitions=multi?2:1;
        // A known initial leader allows a strict backend routing assertion, not inferred from client success.
        if(id.equals(LIFECYCLE) || Set.of(PRODUCER_OUTAGE,CONSUMER_OUTAGE,ALL_OUTAGE).contains(id)) steps.add(new Step.Mutate(new ClusterMutation.MoveLeader(p,new BrokerId(0))));
        steps.add(new Step.StartWorkload()); actions.add(new Open("writer"));
        if(grouped) actions.add(new Metadata("writer"));
        String description;
        if(multi) {
            write(0,"p0");write(1,"p1");at("seeded",false,offsets("seeded",2));
            actions.add(new Open("reader"));actions.add(new PollRecords("reader",2,45000));answers.delivered(ActionRef.generated(actions.size()),List.of(ActionAnswers.at(0,0,"p0"),ActionAnswers.at(1,0,"p1")));actions.add(new Close("reader"));
            assertions.add(new CountOracle(KafkaApiKey.of(1),CountOracle.Target.REQUESTS,Comparison.AT_LEAST,1,"seeded"));
            description="A native ungrouped topic subscription (not a fixed partition assignment) discovers and consumes both partitions; independent Fetch traffic follows seeding.";
        } else if(id.equals(CONCURRENT)) {
            actions.add(new Open("reader"));actions.add(new StartPollWindow("reader",40000));
            at("polling",true,offsets("polling",1));
            for(int i=0;i<5;i++)write(0,"x-"+i);
            at("produced",true,offsets("produced",1));
            actions.add(new JoinPollWindow("reader"));actions.add(new Close("reader"));
            assertions.add(new PartitionTrafficOracle(KafkaApiKey.of(0),p,"polling","produced",5,Integer.MAX_VALUE,OptionalInt.empty(),true,Set.of()));
            description="A distinct ungrouped subscriber starts a bounded 40-second native PollFetches worker, five synchronous native Produces succeed while it is running, then the poll worker joins before cleanup.";
        } else if(Set.of(PRODUCER_OUTAGE,CONSUMER_OUTAGE,ALL_OUTAGE).contains(id)) {
            boolean consuming=id.equals(CONSUMER_OUTAGE), all=id.equals(ALL_OUTAGE);
            write(0,"before-outage");
            if(consuming) {actions.add(new Open("reader"));actions.add(new PollRecords("reader",1,45000));answers.delivered(ActionRef.generated(actions.size()),List.of(ActionAnswers.at(0,0,"before-outage")));}
            var down=new ArrayList<Step>(); var up=new ArrayList<Step>();
            for(int broker=0;broker<(all?2:1);broker++) {
                var timing=consuming?Step.MutationTiming.DURING_WORKLOAD:Step.MutationTiming.QUIESCENT;
                down.add(new Step.Mutate(new ClusterMutation.SetBrokerAvailability(new BrokerId(broker),BrokerAvailability.UNAVAILABLE),timing));
                up.add(new Step.Mutate(new ClusterMutation.SetBrokerAvailability(new BrokerId(broker),BrokerAvailability.AVAILABLE),timing));
            }
            at("outage",consuming,down.toArray(Step[]::new));
            if(consuming) {actions.add(new PollNative("reader",PollMode.ONE_CALL,"",true,5000));answers.pollUnrestricted(ActionRef.generated(actions.size()));}
            else {actions.add(new ProduceAttempt("writer",new ActorWorkload.Record(new Fixed(0),"during-outage"),5000,0));answers.outcome(ActionRef.generated(actions.size()),ActionAnswerOracle.AttemptOutcome.EITHER,Set.of());}
            up.add(offsets("restored",1)); at("restored",consuming,up.toArray(Step[]::new));
            actions.add(new ProduceAttempt("writer",new ActorWorkload.Record(new Fixed(0),"after-recovery"),15000,all?90000:60000));answers.outcome(ActionRef.generated(actions.size()),ActionAnswerOracle.AttemptOutcome.SUCCESS,Set.of());
            if(!consuming) actions.add(new Open("reader"));
            if(consuming) {actions.add(new PollNative("reader",PollMode.CONTAINS_VALUE,"after-recovery",true,60000));answers.pollContains(ActionRef.generated(actions.size()),"after-recovery");}
            else if(all) {actions.add(new PollRecords("reader",2,60000));answers.delivered(ActionRef.generated(actions.size()),List.of(ActionAnswers.at(0,0,"before-outage"),ActionAnswers.at(0,1,"after-recovery")));}
            else {actions.add(new PollNative("reader",PollMode.NONEMPTY,"",false,45000));answers.pollNonEmpty(ActionRef.generated(actions.size()));}
            actions.add(new Close("reader"));
            at("recovered",false,offsets("recovered",1));
            assertions.add(new PartitionTrafficOracle(KafkaApiKey.of(0),p,"restored","recovered",1,Integer.MAX_VALUE,OptionalInt.of(0),true,Set.of()));
            description=consuming?"The original subscriber polls during an unreachable leader's outage and recovers without recreating its client or the system under test.":all?"With both brokers unavailable a bounded diagnostic Produce is attempted; after restoration the same producer succeeds and a fresh subscriber reads precisely both durable records.":"With its current leader unavailable a bounded diagnostic Produce is attempted, then the same producer resumes and a fresh subscriber reads a record without recreating the system under test.";
        } else if(id.equals(LIFECYCLE)) {
            for(int i=1;i<=3;i++)write(0,"lifecycle-"+i);
            var heartbeat=new RuleId("live-heartbeat");
            at("seeded",false,topology("before"),offsets("seeded",1),observe(heartbeat));
            actions.add(new Open("reader"));actions.add(new AwaitValues("reader",List.of("lifecycle-1","lifecycle-2","lifecycle-3"),45000));answers.valuesExactly(ActionRef.generated(actions.size()),List.of("lifecycle-1","lifecycle-2","lifecycle-3"));
            actions.add(new CommitConsumed("reader",60000));
            at("committed",true,new Step.AwaitObservation(heartbeat,Optional.of(Duration.ofSeconds(20))),committed("committed"));
            actions.add(new Close("reader"));
            at("left",false,topology("after"),offsets("ended",1));
            var expects=new ArrayList<GroupTrafficOracle.Expected>();
            for(int api:List.of(8,9,10,11,12,13,14)) expects.add(new GroupTrafficOracle.Expected(api,api==9?0:1,Integer.MAX_VALUE,api==10||api==9?"":"before",Set.of()));
            assertions.add(new GroupTrafficOracle(group,"before","after",expects,List.of(),false,true));
            assertions.add(new PartitionTrafficOracle(KafkaApiKey.of(1),p,"seeded","ended",1,Integer.MAX_VALUE,OptionalInt.of(0),false,Set.of()));
            assertions.add(new StateInvariantOracle("native commit is durable",List.of(new StateInvariant.CommittedOffset("committed",p,Comparison.EXACTLY,3))));
            description="Native classic group lifecycle: exact records, own offset commit, live Heartbeat and explicit LeaveGroup, all required coordinator-routed traffic on its coordinator, Fetch on its leader, Join before Sync.";
        } else if(id.equals(MOVE)) {
            write(0,"before-move");actions.add(new Open("reader"));actions.add(new AwaitValues("reader",List.of("before-move"),45000));answers.valuesExactly(ActionRef.generated(actions.size()),List.of("before-move"));
            var move=new RuleId("heartbeat-move");var heartbeat=new RuleId("recovered-heartbeat");
            at("joined",true,topology("before"),new Step.Inject(new FaultRule(move,RequestSelector.ofGroup(KafkaApiKey.of(12),group,new Occurrence(1,OccurrenceScope.CLUSTER)),RequestPhase.BEFORE_APPLY,new RuleAction.ApplyMutation(ClusterMutation.MoveGroupCoordinator.of(group)))),new Step.AwaitFaultApplied(move,Duration.ofSeconds(30)),topology("moved"));
            write(0,"after-move");actions.add(new AwaitValues("reader",List.of("before-move","after-move"),60000));answers.valuesExactly(ActionRef.generated(actions.size()),List.of("before-move","after-move"));actions.add(new CommitConsumed("reader",60000));
            at("committed",true,observe(heartbeat),new Step.AwaitObservation(heartbeat,Optional.of(Duration.ofSeconds(30))),topology("after"),committed("committed"));
            actions.add(new Close("reader"));
            var expects=new ArrayList<GroupTrafficOracle.Expected>();
            for(int api:List.of(8,9,10,11,12,13,14)) expects.add(new GroupTrafficOracle.Expected(api,api==12?1:0,Integer.MAX_VALUE,api==12?"moved":"",Set.of(),api==12));
            assertions.add(new FaultAppliedAssertion(move,1));
            // Prove the move using the pre-fault and terminal snapshots, and the routed heartbeat strictly after the move.
            assertions.add(new GroupTrafficOracle(group,"before","after",List.of(8,9,10,11,12,13,14).stream().map(api->new GroupTrafficOracle.Expected(api,api==12?1:0,Integer.MAX_VALUE,"",Set.of())).toList(),List.of(),true));
            assertions.add(new GroupTrafficOracle(group,"moved","after",expects,List.of(),false));
            assertions.add(new StateInvariantOracle("recovered native generation commits",List.of(new StateInvariant.CommittedOffset("committed",p,Comparison.EXACTLY,2))));
            description="An established classic consumer's own Heartbeat triggers a coordinator move. The same client consumes exactly the next record and commits; independent topology and post-move Heartbeat traffic prove recovery to the new coordinator.";
        } else throw new IllegalArgumentException("unknown native consumer recipe");
        actions.add(new Close("writer"));steps.add(new Step.AwaitWorkload());
        answers.oracle().ifPresent(assertions::add);
        var scenario=new Scenario(id,new ClusterSpecification(2,List.of(new TopicSpec(topic,partitions)),KafkaTarget.of(3,7)),Set.of(),steps,assertions,Duration.ofMinutes(5));
        return new Catalogue.Entry(id,"1",description,scenario,params,bound,topic,group,List.of(description),Optional.of(PlanBuilder.generated(topic,List.of(grouped?Actor.idempotentProducer("writer"):Actor.producer("writer",1),grouped?Actor.consumer("reader",group,false):Actor.subscribedConsumer("reader")),actions)));
    }
    private void write(int partition,String value){actions.add(new Produce("writer",List.of(new ActorWorkload.Record(new Fixed(partition),value))));}
    private void at(String n,boolean live,Step... inside){actions.add(new Checkpoint(n));steps.add(new Step.AwaitWorkloadCheckpoint(n,live?Step.CheckpointMode.LIVE_CONTROL_LANE:Step.CheckpointMode.QUIESCENT));steps.addAll(List.of(inside));steps.add(new Step.ResumeWorkload(n));}
    private Step.Witness topology(String n){return new Step.Witness(n,new StateRequest(new StateQuery.Topology(Set.of(topic),Set.of(group)),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED);}
    private Step.Witness committed(String n){return new Step.Witness(n,new StateRequest(new StateQuery.CommittedOffsets(group,Set.of(p)),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED);}
    private Step.Witness offsets(String n,int partitions){var ps=new HashSet<TopicPartition>();for(int i=0;i<partitions;i++)ps.add(new TopicPartition(topic,i));return new Step.Witness(n,new StateRequest(new StateQuery.PartitionOffsets(ps),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED);}
    private Step.PrepareObservation observe(RuleId id){return new Step.PrepareObservation(id,RequestSelector.ofGroup(KafkaApiKey.of(12),group,new Occurrence(1,OccurrenceScope.CLUSTER)));}
}
