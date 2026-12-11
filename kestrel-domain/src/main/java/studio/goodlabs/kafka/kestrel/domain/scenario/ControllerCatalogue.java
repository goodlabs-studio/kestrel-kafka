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
import studio.goodlabs.kafka.kestrel.domain.kafka.*;
import studio.goodlabs.kafka.kestrel.domain.state.*;
import studio.goodlabs.kafka.kestrel.domain.fault.*;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;
final class ControllerCatalogue {
    static final String ID="metadata.controller-advertisement-follow";
    private static final Fragment.Parameter TOPIC=Fragment.Parameter.string("topic","[A-Za-z][A-Za-z0-9_-]{0,63}",Optional.of("orders"));
    private final String topic;private final TopicPartition p;
    private final List<Action> actions=new ArrayList<>();private final List<Step> steps=new ArrayList<>();private final List<Assertion> assertions=new ArrayList<>();
    private ControllerCatalogue(String topic){this.topic=topic;p=new TopicPartition(topic,0);}
    static Catalogue.Entry instantiate(String id,Map<String,String> args){return new ControllerCatalogue(Fragment.binding(List.of(TOPIC),args).apply("${topic}")).build();}
    private Catalogue.Entry build(){
        var metadata=new RuleId("advertised-metadata");
        steps.add(new Step.Mutate(new ClusterMutation.SetController(new BrokerId(0))));steps.add(new Step.Mutate(new ClusterMutation.SetControllerForwarding(true)));steps.add(new Step.StartWorkload());
        actions.add(new Open("retained"));actions.add(new Open("native"));actions.add(new Open("fresh"));
        probe("retained",0);at("before-first",offsets("before-first"));int first=actions.size()+1;
        actions.add(new ControllerExchange("native",true,0,topic+"-first",1,false,20000));
        at("advertise",offsets("first-done"),patch(metadata,3));
        assertions.add(new ControllerCreateOracle("native",ActionRef.legacy(first),"before-first","first-done",0,0));
        probe("retained",1);probe("fresh",1);actions.add(new Close("fresh"));steps.add(new Step.AwaitFaultApplied(metadata,Duration.ofSeconds(20)));
        at("before-follow",offsets("before-follow"));int follow=actions.size()+1;
        actions.add(new ControllerExchange("native",true,1,topic+"-follow",64,true,45000));
        at("withdraw",offsets("follow-done"),new Step.DisarmFault(metadata));
        assertions.add(new ControllerCreateOracle("native",ActionRef.legacy(follow),"before-follow","follow-done",1,0));
        probe("retained",0);actions.add(new Close("retained"));actions.add(new Close("native"));steps.add(new Step.AwaitWorkload());
        String description="The native controller remains broker zero. A persistent Metadata advertisement patch names broker one (the original also armed a DescribeCluster patch, but no client request or assertion of the scenario ever exercised it, and a rule that never matches leaves a run INVALID); exact retained and fresh all-topics Metadata observe the change, and the same refreshing native admin client sends a successful creation to broker one, independently correlated with actual delegation to broker zero. Withdrawal restores the next retained answer.";
        var scenario=new Scenario(ID,new ClusterSpecification(2,List.of(new TopicSpec(topic,1)),KafkaTarget.of(3,7)),Set.of(),steps,assertions,Duration.ofMinutes(4));
        return new Catalogue.Entry(ID,"1",description,scenario,List.of(TOPIC),Map.of("topic",topic),topic,"",List.of(),List.of(description),false,Optional.empty(),Optional.of(PlanBuilder.legacy(topic,List.of(Actor.wire("retained"),Actor.wire("native"),Actor.wire("fresh")),actions)));
    }
    private void probe(String actor,int broker){actions.add(new ControllerExchange(actor,false,broker,"",0,false,10000));}
    private Step.Inject patch(RuleId id,int api){return new Step.Inject(new FaultRule(id,new RequestSelector(KafkaApiKey.of(api),Optional.empty(),Optional.empty(),Occurrence.persistent(1,OccurrenceScope.CLUSTER)),RequestPhase.BEFORE_SEND,new RuleAction.PatchResponse(List.of(new ResponsePatch.SetControllerId(1)))));}
    private Step.Witness offsets(String name){return new Step.Witness(name,new StateRequest(new StateQuery.PartitionOffsets(Set.of(p)),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED);}
    private void at(String name,Step... body){actions.add(new Checkpoint(name));steps.add(new Step.AwaitWorkloadCheckpoint(name));steps.addAll(List.of(body));steps.add(new Step.ResumeWorkload(name));}
}
