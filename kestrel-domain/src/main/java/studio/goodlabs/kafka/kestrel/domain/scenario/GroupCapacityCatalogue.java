// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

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
    private final PlanBuilder plan=new PlanBuilder();
    private final List<Step> steps=new ArrayList<>();
    private final List<Assertion> assertions=new ArrayList<>();
    private GroupCapacityCatalogue(String topic){this.topic=topic;group=topic+"-group";}
    static Catalogue.Entry instantiate(String id,Map<String,String> args){return new GroupCapacityCatalogue(Fragment.binding(List.of(TOPIC),args).apply("${topic}")).build();}
    private Catalogue.Entry build(){
        steps.add(new Step.StartWorkload());
        plan.operation(new Open("lookup"));plan.operation(new Open("first"));plan.operation(new Open("second"));
        at("before-lookup",topology("before-lookup"));
        var keys=List.of(new CoordinatorKey(group,0));
        var lookup=plan.operation(new LookupCoordinator("lookup",CoordinatorKind.GROUP,3,keyNames(keys),false,20000));
        at("after-lookup",topology("after-lookup"));
        assertions.add(new CoordinatorLookupOracle("lookup",lookup.ref(),"before-lookup","after-lookup",CoordinatorKind.GROUP,3,keys,Optional.empty()));
        // the experiment's point is the second member's refusal, not which broker coordinates the group: binding the connections is setup, observed and not judged
        plan.operation(new BindGroupCoordinator("first","lookup",lookup.ref(),20000)).expecting(Expect.observed());
        plan.operation(new BindGroupCoordinator("second","lookup",lookup.ref(),20000)).expecting(Expect.observed());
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
        plan.operation(new Close("second"));plan.operation(new Close("first"));plan.operation(new Close("lookup"));steps.add(new Step.AwaitWorkload());
        var target=new KafkaTarget(new KafkaRelease(3,7),Map.of("group.max.size","1"));
        var compiled=plan.assertions(topic);compiled.wire().ifPresent(assertions::add);compiled.answers().ifPresent(assertions::add);
        var scenario=new Scenario(ID,new ClusterSpecification(2,List.of(new TopicSpec(topic,1)),target),Set.of(),steps,assertions,Duration.ofMinutes(4));
        String description="A genuine group.max.size=1 broker configuration refuses the second classic member with GROUP_MAX_SIZE_REACHED, without rediscovery or displacement; after the first leaves the same second connection joins and heartbeats.";
        return new Catalogue.Entry(ID,"1",description,scenario,List.of(TOPIC),Map.of("topic",topic),topic,group,List.of(description),Optional.of(plan.build(topic,List.of(Actor.wire("lookup"),Actor.classicGroupWire("first",group),Actor.classicGroupWire("second",group)))));
    }
    private void join(String actor){op(actor,JOIN_PHASE_ONE,79);op(actor,JOIN,0);op(actor,SYNC,0);}
    private void op(String actor,GroupOperation op,int code){plan.operation(new GroupExchange(actor,op,OptionalLong.empty(),false,20000,"")).expecting(Expect.wireError(ActorWireReport.Kind.GROUP,code));}
    private void at(String name,Step... body){plan.operation(new Checkpoint(name));steps.add(new Step.AwaitWorkloadCheckpoint(name));steps.addAll(List.of(body));steps.add(new Step.ResumeWorkload(name));}
    private Step.Witness topology(String name){return witness(name,new StateQuery.Topology(Set.of(topic),Set.of(group)));}
    private Step.Witness membership(String name){return witness(name,new StateQuery.GroupState(group));}
    private Step.Witness witness(String name,StateQuery query){return new Step.Witness(name,new StateRequest(query,ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED);}
    private GroupTrafficOracle.Expected e(int api,int count,Integer... codes){return new GroupTrafficOracle.Expected(api,count,count,count==0?"":"occupied",Set.of(codes));}
    private void traffic(String from,String to,List<Integer> order,GroupTrafficOracle.Expected... expected){assertions.add(new GroupTrafficOracle(group,from,to,List.of(expected),order,false));}
}
