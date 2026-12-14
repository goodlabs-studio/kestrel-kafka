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
final class GroupIsolationCatalogue {
    static final String MOVE="consumer.isolated-coordinator-move",FENCE="consumer.duplicate-static-fencing",OUTAGE="consumer.coordinator-outage-expiry";
    static final List<String> IDS=List.of(MOVE,FENCE,OUTAGE);
    private static final Fragment.Parameter TOPIC=Fragment.Parameter.string("topic","[A-Za-z][A-Za-z0-9_-]{0,63}",Optional.of("orders")),GROUP=Fragment.Parameter.string("group","[A-Za-z][A-Za-z0-9_-]{0,63}",Optional.of("orders-group"));
    private final List<Action> actions=new ArrayList<>();private final List<Step> steps=new ArrayList<>();private final List<Assertion> assertions=new ArrayList<>(); private final ActionAnswers answers=new ActionAnswers();private final List<Actor> actors=new ArrayList<>();
    private final String topic,group,steady;private final TopicPartition p;
    private GroupIsolationCatalogue(String topic,String group){this.topic=topic;this.group=group;steady=group+"-other";p=new TopicPartition(topic,0);}
    static Catalogue.Entry instantiate(String id,Map<String,String> args){var binding=Fragment.binding(List.of(TOPIC,GROUP),args);return new GroupIsolationCatalogue(binding.apply("${topic}"),binding.apply("${group}")).build(id);}
    private Catalogue.Entry build(String id){
        boolean moving=id.equals(MOVE),fencing=id.equals(FENCE);if(!IDS.contains(id))throw new IllegalArgumentException("unknown group isolation definition");
        steps.add(new Step.PlaceGroupCoordinator(group,0));if(moving)steps.add(new Step.PlaceGroupCoordinator(steady,0));
        // Keep the data leader available during a coordinator outage; other scenarios need no particular leader.
        if(id.equals(OUTAGE))steps.add(new Step.Mutate(new ClusterMutation.MoveLeader(p,new BrokerId(1))));
        actors.add(Actor.producer("writer",1));actors.add(fencing?Actor.staticConsumer("member",group,group+"-instance",6000,300):Actor.consumer("member",group,false));
        steps.add(new Step.StartWorkload());actions.add(new Open("writer"));actions.add(new Open("member"));
        if(moving){actors.add(Actor.consumer("steady",steady,false));actions.add(new Open("steady"));}
        write("before");actions.add(new AwaitValues("member",List.of("before"),45000));answers.valuesIncluding(ActionRef.generated(actions.size()),List.of("before"));if(moving){actions.add(new AwaitValues("steady",List.of("before"),45000));answers.valuesIncluding(ActionRef.generated(actions.size()),List.of("before"));}
        String description;
        if(moving){
            var move=new RuleId("move");var next=new RuleId("successor");var quiet=new RuleId("steady-heartbeat");
            at("move",topology("before"),new Step.Inject(new FaultRule(move,RequestSelector.ofGroup(KafkaApiKey.of(12),group,new Occurrence(1,OccurrenceScope.CLUSTER)),RequestPhase.BEFORE_APPLY,new RuleAction.ApplyMutation(new ClusterMutation.MoveGroupCoordinator(group,Optional.of(new BrokerId(1)))))),new Step.AwaitFaultApplied(move,Duration.ofSeconds(30)),topology("moved"),observe(next,group,1),observe(quiet,steady,0));
            write("after");actions.add(new AwaitValues("member",List.of("after"),60000));answers.valuesIncluding(ActionRef.generated(actions.size()),List.of("after"));actions.add(new AwaitValues("steady",List.of("after"),60000));answers.valuesIncluding(ActionRef.generated(actions.size()),List.of("after"));
            at("heartbeats",waitFor(next,30),waitFor(quiet,20));at("done",topology("after"));actions.add(new CheckConsumerErrors("steady",OptionalInt.empty(),false,1000));answers.noConsumerErrors(ActionRef.generated(actions.size()));
            assertions.add(new FaultAppliedAssertion(move,1));assertions.add(new GroupTrafficOracle(group,"before","after",traffic("",true,false),List.of(),true));
            assertions.add(new GroupResponseOracle(group,"before","after","before",List.of(12),16,List.of()));
            // The successor observation establishes actual Heartbeat traffic; require a successful answer too.
            assertions.add(new GroupResponseOracle(group,"before","after","moved",List.of(12),0,List.of()));
            assertions.add(new GroupTrafficOracle(steady,"before","after",traffic("before",false,true),List.of(),false));assertions.add(new GroupTrafficOracle(steady,"before","after",traffic("after",false,true),List.of(),false));
            actions.add(new Close("steady"));description="Two live groups share broker zero. Only the moving group's own Heartbeat moves its coordinator; the other group keeps its route, does not rediscover or rejoin, surfaces no poll error and consumes the next record.";
        }else if(fencing){
            at("before-fence",membership("initial"),topology("before"));actors.add(Actor.staticConsumer("duplicate",group,group+"-instance",6000,300));actions.add(new Open("duplicate"));actions.add(new CheckConsumerErrors("member",OptionalInt.of(82),true,45000));answers.consumerError(ActionRef.generated(actions.size()),82,true);at("fenced",topology("after"));
            assertions.add(StateFacts.members(group,"initial",1,"",StateInvariant.MembershipRelation.ANY,""));
            assertions.add(new GroupResponseOracle(group,"before","after","before",List.of(11,12,14),82,List.of(10)));
            assertions.add(new GroupTrafficOracle(group,"before","after",traffic("before",true,false),List.of(),false));assertions.add(new GroupTrafficOracle(group,"before","after",traffic("after",true,false),List.of(),false));
            actions.add(new Close("duplicate"));description="A second native client with the same static instance id causes an actual FENCED_INSTANCE_ID response. The first client's background poll surfaces the non-retriable Kafka error; no group rediscovery follows the observed fencing response and all membership traffic stays on the retained coordinator.";
        }else{
            var old=new RuleId("old-heartbeat");at("outage",membership("initial"),observe(old,group,0),waitFor(old,30),topology("before"),new Step.Mutate(new ClusterMutation.SetBrokerAvailability(new BrokerId(0),BrokerAvailability.UNAVAILABLE),Step.MutationTiming.DURING_WORKLOAD),new Step.AwaitGroupEmpty("expired","initial",group,Duration.ofSeconds(45)),new Step.Mutate(new ClusterMutation.SetBrokerAvailability(new BrokerId(0),BrokerAvailability.AVAILABLE),Step.MutationTiming.DURING_WORKLOAD));
            write("after");actions.add(new AwaitValues("member",List.of("after"),90000));answers.valuesIncluding(ActionRef.generated(actions.size()),List.of("after"));at("rejoined",membership("rejoined"));
            assertions.add(StateFacts.members(group,"initial",1,"",StateInvariant.MembershipRelation.ANY,""));assertions.add(new GroupOutageOracle(group,"initial","expired","before"));assertions.add(StateFacts.members(group,"rejoined",1,"initial",StateInvariant.MembershipRelation.DISJOINT,""));description="The coordinator becomes unavailable after a witnessed live Heartbeat. The old member expires with no Heartbeat after the first recorded outage close; the same native client rejoins under a new member id and consumes after restoration.";
        }
        actions.add(new Close("member"));actions.add(new Close("writer"));steps.add(new Step.AwaitWorkload());
        steps.add(new Step.Witness("log",new StateRequest(new StateQuery.LogRead(p,16,ReadIsolation.READ_UNCOMMITTED),ConsistencyGuarantee.UNORDERED),Step.WitnessTiming.AFTER_WORKLOAD));assertions.add(new LogValuesOracle("log",p,fencing?List.of("before"):List.of("before","after"),Set.of()));
        answers.oracle().ifPresent(assertions::add);
        var scenario=new Scenario(id,new ClusterSpecification(2,List.of(new TopicSpec(topic,1)),KafkaTarget.of(3,7)),Set.of(),steps,assertions,Duration.ofMinutes(6));
        return new Catalogue.Entry(id,"1",description,scenario,List.of(TOPIC,GROUP),Map.of("topic",topic,"group",group),topic,group,List.of(description),Optional.of(PlanBuilder.generated(topic,actors,actions)));
    }
    private void write(String v){actions.add(new Produce("writer",List.of(new ActorWorkload.Record(new Fixed(0),v)),45000));}
    private void at(String name,Step... body){actions.add(new Checkpoint(name));steps.add(new Step.AwaitWorkloadCheckpoint(name,Step.CheckpointMode.LIVE_CONTROL_LANE));steps.addAll(List.of(body));steps.add(new Step.ResumeWorkload(name));}
    private Step.Witness topology(String name){return new Step.Witness(name,new StateRequest(new StateQuery.Topology(Set.of(topic),(actors.stream().anyMatch(a->a.id().equals("steady"))?Set.of(group,steady):Set.of(group))),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED);}
    private Step.Witness membership(String name){return new Step.Witness(name,new StateRequest(new StateQuery.GroupState(group),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED);}
    private static Step.PrepareObservation observe(RuleId id,String group,int broker){return new Step.PrepareObservation(id,RequestSelector.ofGroup(KafkaApiKey.of(12),group,new Occurrence(1,OccurrenceScope.CLUSTER)).onBroker(broker));}
    private static Step.AwaitObservation waitFor(RuleId id,int seconds){return new Step.AwaitObservation(id,Optional.of(Duration.ofSeconds(seconds)));}
    private static List<GroupTrafficOracle.Expected> traffic(String route,boolean rediscovery,boolean clean){var result=new ArrayList<GroupTrafficOracle.Expected>();for(int api:List.of(8,9,10,11,12,13,14))result.add(new GroupTrafficOracle.Expected(api,clean&&api==12?1:0,(!rediscovery && api==10 || clean && api==11)?0:Integer.MAX_VALUE,Set.of(8,11,12,14).contains(api)?route:"",clean?Set.of(0):Set.of()));return result;}
}
