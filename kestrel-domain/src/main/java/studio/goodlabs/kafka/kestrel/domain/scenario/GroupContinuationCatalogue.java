// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package studio.goodlabs.kafka.kestrel.domain.scenario;

import studio.goodlabs.kafka.kestrel.domain.assertion.ActionAnswerOracle;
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

/** Native group retry and recovery, with independent completed-trace verdicts. */
final class GroupContinuationCatalogue {
    static final String LOADING="consumer.commit-coordinator-loading", UNAVAILABLE="consumer.commit-unavailable-isolation",
            MOVE="consumer.membership-errors-then-move";
    static final List<String> IDS=List.of(LOADING,UNAVAILABLE,MOVE);
    private static final Fragment.Parameter TOPIC=Fragment.Parameter.string("topic","[A-Za-z][A-Za-z0-9_-]{0,63}",Optional.of("orders"));
    private static final Fragment.Parameter GROUP=Fragment.Parameter.string("group","[A-Za-z][A-Za-z0-9_-]{0,63}",Optional.of("orders-group"));
    private final String topic,group,other;
    private final TopicPartition partition;
    private final List<Actor> actors=new ArrayList<>();
    private final List<Action> actions=new ArrayList<>();
    private final List<Step> steps=new ArrayList<>();
    private final List<Assertion> assertions=new ArrayList<>();
    private final ActionAnswers answers=new ActionAnswers();
    private GroupContinuationCatalogue(String topic,String group) {
        this.topic=topic;this.group=group;other=group+"-other";partition=new TopicPartition(topic,0);
    }
    static Catalogue.Entry instantiate(String id,Map<String,String> arguments) {
        var binding=Fragment.binding(List.of(TOPIC,GROUP),arguments);
        return new GroupContinuationCatalogue(binding.apply("${topic}"),binding.apply("${group}")).build(id);
    }
    private Catalogue.Entry build(String id) {
        actors.add(Actor.producer("writer",1));actors.add(Actor.consumer("member",group,false));
        steps.add(new Step.StartWorkload());actions.add(new Open("writer"));actions.add(new Metadata("writer"));
        String description;
        if(id.equals(MOVE)) {
            write("before");actions.add(new Open("member"));actions.add(new AwaitValues("member",List.of("before"),45000));answers.valuesIncluding(ActionRef.generated(actions.size()),List.of("before"));
            var rebalance=new RuleId("rebalance"); var generation=new RuleId("generation"); var move=new RuleId("move"); var rejoined=new RuleId("rejoined"); var successor=new RuleId("successor-heartbeat"); var recovered=new RuleId("recovered");
            at("membership-errors",topology("original"),membership("initial",group),error(rebalance,12,27,1),waitApplied(rebalance),error(generation,12,22,1),waitApplied(generation),observe(rejoined,group),waitObserved(rejoined,30),topology("membership-recovered"),membership("rejoined-state",group));
            // Only after the membership-only recovery window is closed may the actual move be armed.
            at("move",topology("move-armed"),new Step.PrepareObservation(successor,RequestSelector.ofGroup(KafkaApiKey.of(12),group,new Occurrence(3,OccurrenceScope.CLUSTER,1))),new Step.Inject(new FaultRule(move,selector(12,group,1),RequestPhase.BEFORE_APPLY,new RuleAction.ApplyMutation(ClusterMutation.MoveGroupCoordinator.of(group)))),waitApplied(move),topology("moved"));
            write("after-move");actions.add(new AwaitValues("member",List.of("after-move"),60000));answers.valuesIncluding(ActionRef.generated(actions.size()),List.of("after-move"));
            // The first Heartbeat after the move triggers it; the second is answered NOT_COORDINATOR by the old coordinator; the third is the first the member can send to the
            // successor (the original waited 30 s for a Heartbeat on it). Waiting for the third also holds if the client reaches the successor sooner.
            at("recovered",waitObserved(successor,30),topology("final"),membership("final-state",group));
            assertions.add(new GroupTrafficOracle(group,"original","membership-recovered",groupTraffic("original",false,true,false),List.of(),false,true));
            // A real Heartbeat in the membership-only window must also match the final coordinator of that window.
            assertions.add(new GroupTrafficOracle(group,"original","membership-recovered",groupTraffic("membership-recovered",false,true,false),List.of(),false,true));
            assertions.add(new GroupTrafficOracle(group,"original","final",groupTraffic("",true,false,false),List.of(),true));
            // The original body required the member's Heartbeat on the successor and consumption after the move; it did not require a JoinGroup. kfake keeps the
            // group's membership across a coordinator move, so the native member rediscovers and heartbeats on the successor without rejoining.
            var routed=new ArrayList<>(groupTraffic("",true,false,false));
            routed.replaceAll(e->e.api()==12?new GroupTrafficOracle.Expected(12,1,Integer.MAX_VALUE,"moved",Set.of(),true):e);
            assertions.add(new GroupTrafficOracle(group,"move-armed","final",routed,List.of(),false));
            assertions.add(new GroupRecoveryOracle("rejoined-state",Optional.of("initial"),Set.of(partition),1));
            assertions.add(StateFacts.members(group,"final-state",1,"",StateInvariant.MembershipRelation.ANY,"moved"));
            for(var rule:List.of(rebalance,generation,move)) assertions.add(new FaultAppliedAssertion(rule,1));
            description="Membership-state Heartbeat errors 27 and 22 recover without coordinator rediscovery; only then the group's own Heartbeat moves its coordinator, and the same native member consumes and heartbeats on the new route.";
        } else {
            boolean isolation=id.equals(UNAVAILABLE);
            if(!isolation && !id.equals(LOADING)) throw new IllegalArgumentException("unknown group continuation");
            var values=new ArrayList<String>();for(int i=0;i<10;i++){values.add("r"+i);write("r"+i);}
            actions.add(new Open("member"));actions.add(new AwaitValues("member",values,45000));answers.valuesExactly(ActionRef.generated(actions.size()),values);
            if(isolation) {actors.add(Actor.consumer("steady",other,false));actions.add(new Open("steady"));actions.add(new AwaitValues("steady",values,45000));answers.valuesExactly(ActionRef.generated(actions.size()),values);}
            int code=isolation?15:14;
            var rule=new RuleId("commit-refusal"); var heartbeat=new RuleId("post-commit-heartbeat");
            at("before-commit",topology("before"),offsets("before-offsets"),membership("member-before",group),error(rule,8,code,2));
            // Native retry, not a recipe loop over manual commit attempts.
            actions.add(new CommitConsumed("member",isolation?30000:40000));
            at("committed",observe(heartbeat,isolation?other:group),waitObserved(heartbeat,20),committed("committed"),offsets("after-offsets"),topology("after"),membership("member-after",group));
            assertions.add(new FaultAppliedAssertion(rule,2));
            assertions.add(new PartitionResponseWindowOracle(KafkaApiKey.of(8),partition,"before-offsets","after-offsets",OptionalInt.empty(),code,2,2,Optional.of(group)));
            assertions.add(new PartitionResponseWindowOracle(KafkaApiKey.of(8),partition,"before-offsets","after-offsets",OptionalInt.empty(),0,1,Integer.MAX_VALUE,Optional.of(group)));
            assertions.add(new StateInvariantOracle("retried native commit is durable",List.of(new StateInvariant.CommittedOffset("committed",partition,Comparison.EXACTLY,10))));
            // Both keep the primary coordinator and membership. The original body forbade rejoin and any request on another coordinator but did not forbid
            // the client's own FindCoordinator after a refusal (the native client sends one, answered with the same coordinator), so rediscovery is counted, not forbidden.
            var primary=groupTraffic("before",true,false,false);
            if(!isolation) primary.replaceAll(e->e.api()==11?new GroupTrafficOracle.Expected(11,0,0,e.coordinatorWitness(),e.errors()):e);
            primary.replaceAll(e->e.api()==8?new GroupTrafficOracle.Expected(8,3,Integer.MAX_VALUE,"before",Set.of(0,code)):isolation&&e.api()==12?new GroupTrafficOracle.Expected(12,0,Integer.MAX_VALUE,"",Set.of()):e);
            if(isolation) {
                assertions.add(new GroupTrafficOracle(group,"before","after",primary,List.of(),false));
                var steady=groupTraffic("before",false,false,true);
                assertions.add(new GroupTrafficOracle(other,"before","after",steady,List.of(),false));
                assertions.add(new GroupTrafficOracle(other,"before","after",groupTraffic("after",false,false,true),List.of(),false));
            } else {
                assertions.add(new GroupTrafficOracle(group,"before","after",primary,List.of(),false));
                var after=groupTraffic("after",true,false,false);after.replaceAll(e->e.api()==11?new GroupTrafficOracle.Expected(11,0,0,e.coordinatorWitness(),e.errors()):e);
                assertions.add(new GroupTrafficOracle(group,"before","after",after,List.of(),false));
                assertions.add(StateFacts.members(group,"member-after",1,"member-before",StateInvariant.MembershipRelation.SAME,"before"));
            }
            if(isolation) actions.add(new Close("steady"));
            description=isolation?"A native commit retries two scoped COORDINATOR_NOT_AVAILABLE refusals within 30 seconds; the other live group remains error-free, does not rejoin or rediscover, and continues to heartbeat on its unchanged coordinator.":"A native commit retries two scoped COORDINATOR_LOAD_IN_PROGRESS refusals, advances its durable offset to ten, and the same member heartbeats on the retained coordinator without rejoining.";
        }
        actions.add(new Close("member"));actions.add(new Close("writer"));steps.add(new Step.AwaitWorkload());
        answers.oracle().ifPresent(assertions::add);
        var scenario=new Scenario(id,new ClusterSpecification(2,List.of(new TopicSpec(topic,1)),KafkaTarget.of(3,7)),Set.of(),steps,assertions,Duration.ofMinutes(5));
        return new Catalogue.Entry(id,"1",description,scenario,List.of(TOPIC,GROUP),Map.of("topic",topic,"group",group),topic,group,List.of(description),Optional.of(PlanBuilder.generated(topic,actors,actions)));
    }
    private List<GroupTrafficOracle.Expected> groupTraffic(String route,boolean rediscovery,boolean rejoin,boolean clean) {
        var result=new ArrayList<GroupTrafficOracle.Expected>();
        for(int api:List.of(8,9,10,11,12,13,14)) {
            int min=api==12 || rejoin&&(api==11||api==14)?1:0;
            int max=api==10&&!rediscovery || !rediscovery&&!rejoin&&api==11 || clean&&(api==11||api==14)?0:Integer.MAX_VALUE;
            result.add(new GroupTrafficOracle.Expected(api,min,max,api==10?"":route,clean?Set.of(0):Set.of()));
        }
        return result;
    }
    private void write(String value){actions.add(new Produce("writer",List.of(new ActorWorkload.Record(new Fixed(0),value))));}
    private void at(String name,Step... inside){actions.add(new Checkpoint(name));steps.add(new Step.AwaitWorkloadCheckpoint(name,Step.CheckpointMode.LIVE_CONTROL_LANE));steps.addAll(List.of(inside));steps.add(new Step.ResumeWorkload(name));}
    private RequestSelector selector(int api,String key,int count){return RequestSelector.ofGroup(KafkaApiKey.of(api),key,new Occurrence(1,OccurrenceScope.CLUSTER,count));}
    private Step.Inject error(RuleId rule,int api,int code,int count){return new Step.Inject(new FaultRule(rule,selector(api,group,count),RequestPhase.BEFORE_APPLY,new RuleAction.ReturnError(KafkaErrorCode.of(code))));}
    private Step.AwaitFaultApplied waitApplied(RuleId id){return new Step.AwaitFaultApplied(id,Duration.ofSeconds(30));}
    private Step.PrepareObservation observe(RuleId id,String key){return new Step.PrepareObservation(id,selector(12,key,1));}
    private Step.AwaitObservation waitObserved(RuleId id,int seconds){return new Step.AwaitObservation(id,Optional.of(Duration.ofSeconds(seconds)));}
    private Step.Witness topology(String name){return witness(name,new StateQuery.Topology(Set.of(topic),actors.stream().anyMatch(a->a.id().equals("steady"))?Set.of(group,other):Set.of(group)));}
    private Step.Witness membership(String name,String key){return witness(name,new StateQuery.GroupState(key));}
    private Step.Witness offsets(String name){return witness(name,new StateQuery.PartitionOffsets(Set.of(partition)));}
    private Step.Witness committed(String name){return witness(name,new StateQuery.CommittedOffsets(group,Set.of(partition)));}
    private Step.Witness witness(String name,StateQuery query){return new Step.Witness(name,new StateRequest(query,ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED);}
}
