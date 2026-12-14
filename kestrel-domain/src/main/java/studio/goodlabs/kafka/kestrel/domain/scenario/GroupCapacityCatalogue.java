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
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.GroupOperation.*;

/** Real broker capacity, not an injected refusal. Both clients retain their coordinator connection. */
final class GroupCapacityCatalogue {
    static final String ID="consumer.group-capacity-retained";
    private static final Fragment.Parameter TOPIC=Fragment.Parameter.string("topic","[A-Za-z][A-Za-z0-9_-]{0,63}",Optional.of("orders"));
    private final String topic,group;
    private final List<Action> actions=new ArrayList<>();
    private final List<Step> steps=new ArrayList<>();
    private final List<Assertion> assertions=new ArrayList<>();
    private final WireExpectations wire=new WireExpectations();
    private final ActionAnswers answers=new ActionAnswers();
    private GroupCapacityCatalogue(String topic){this.topic=topic;group=topic+"-group";}
    static Catalogue.Entry instantiate(String id,Map<String,String> args){return new GroupCapacityCatalogue(Fragment.binding(List.of(TOPIC),args).apply("${topic}")).build();}
    private Catalogue.Entry build(){
        steps.add(new Step.StartWorkload());
        actions.add(new Open("lookup"));actions.add(new Open("first"));actions.add(new Open("second"));
        at("before-lookup",topology("before-lookup"));
        int ordinal=actions.size()+1;var keys=List.of(new CoordinatorKey(group,0));
        actions.add(new LookupCoordinator("lookup",CoordinatorKind.GROUP,3,keyNames(keys),false,20000));
        at("after-lookup",topology("after-lookup"));
        assertions.add(new CoordinatorLookupOracle("lookup",ActionRef.generated(ordinal),"before-lookup","after-lookup",CoordinatorKind.GROUP,3,keys,Optional.empty()));
        actions.add(new BindGroupCoordinator("first","lookup",ActionRef.generated(ordinal),20000));
        // the experiment's point is the second member's refusal, not which broker coordinates the group: binding the connections is setup, observed and not judged
        answers.observed(ActionRef.generated(actions.size()));
        actions.add(new BindGroupCoordinator("second","lookup",ActionRef.generated(ordinal),20000));
        answers.observed(ActionRef.generated(actions.size()));
        join("first");
        at("occupied",topology("occupied"),membership("initial"));
        op("second",JOIN,81);op("first",HEARTBEAT,0);
        at("refused",topology("refused"),membership("unchanged"));
        assertions.add(StateFacts.members(group,"initial",1,"",StateInvariant.MembershipRelation.ANY,"after-lookup"));
        assertions.add(StateFacts.members(group,"unchanged",1,"initial",StateInvariant.MembershipRelation.SAME,"occupied"));
        traffic("occupied","refused",List.of(11,12),e(11,1,81),e(12,1,0),e(10,0));
        op("first",LEAVE,0);at("vacant",topology("vacant"),membership("empty"));
        assertions.add(StateFacts.members(group,"empty",0,"",StateInvariant.MembershipRelation.ANY,""));
        traffic("refused","vacant",List.of(13),e(13,1,0),e(10,0));
        join("second");op("second",HEARTBEAT,0);
        at("admitted",topology("admitted"),membership("replacement"));
        traffic("vacant","admitted",List.of(11,11,14,12),e(11,2,0,79),e(14,1,0),e(12,1,0),e(10,0));
        assertions.add(StateFacts.members(group,"replacement",1,"initial",StateInvariant.MembershipRelation.DISJOINT,"vacant"));
        actions.add(new Close("second"));actions.add(new Close("first"));actions.add(new Close("lookup"));steps.add(new Step.AwaitWorkload());
        var target=new KafkaTarget(new KafkaRelease(3,7),Map.of("group.max.size","1"));
        wire.oracle().ifPresent(assertions::add);
        answers.oracle().ifPresent(assertions::add);
        var scenario=new Scenario(ID,new ClusterSpecification(2,List.of(new TopicSpec(topic,1)),target),Set.of(),steps,assertions,Duration.ofMinutes(4));
        String description="A genuine group.max.size=1 broker configuration refuses the second classic member with GROUP_MAX_SIZE_REACHED, without rediscovery or displacement; after the first leaves the same second connection joins and heartbeats.";
        return new Catalogue.Entry(ID,"1",description,scenario,List.of(TOPIC),Map.of("topic",topic),topic,group,List.of(description),Optional.of(PlanBuilder.generated(topic,List.of(Actor.wire("lookup"),Actor.classicGroupWire("first",group),Actor.classicGroupWire("second",group)),actions)));
    }
    private void join(String actor){op(actor,JOIN_PHASE_ONE,79);op(actor,JOIN,0);op(actor,SYNC,0);}
    private void op(String actor,GroupOperation op,int code){actions.add(new GroupExchange(actor,op,OptionalLong.empty(),false,20000,""));wire.group(ActionRef.generated(actions.size()),code);}
    private void at(String name,Step... body){actions.add(new Checkpoint(name));steps.add(new Step.AwaitWorkloadCheckpoint(name));steps.addAll(List.of(body));steps.add(new Step.ResumeWorkload(name));}
    private Step.Witness topology(String name){return witness(name,new StateQuery.Topology(Set.of(topic),Set.of(group)));}
    private Step.Witness membership(String name){return witness(name,new StateQuery.GroupState(group));}
    private Step.Witness witness(String name,StateQuery query){return new Step.Witness(name,new StateRequest(query,ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED);}
    private GroupTrafficOracle.Expected e(int api,int count,Integer... codes){return new GroupTrafficOracle.Expected(api,count,count,count==0?"":"occupied",Set.of(codes));}
    private void traffic(String from,String to,List<Integer> order,GroupTrafficOracle.Expected... expected){assertions.add(new GroupTrafficOracle(group,from,to,List.of(expected),order,false));}
}
