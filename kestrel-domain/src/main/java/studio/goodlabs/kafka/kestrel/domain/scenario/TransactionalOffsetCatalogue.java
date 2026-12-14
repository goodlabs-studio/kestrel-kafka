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
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.TransactionOperation.*;
final class TransactionalOffsetCatalogue {
    static final String ID="consumer.transactional-offset-stability";
    private static final Fragment.Parameter TOPIC=Fragment.Parameter.string("topic","[A-Za-z][A-Za-z0-9_-]{0,63}",Optional.of("orders"));
    static Catalogue.Entry instantiate(String id,Map<String,String> args){
        String topic=Fragment.binding(List.of(TOPIC),args).apply("${topic}"),group="group-"+topic,txn="txn-"+topic;
        var p=new TopicPartition(topic,0);var actions=new ArrayList<Action>();var steps=new ArrayList<Step>();
        var wire=new WireExpectations();var answers=new ActionAnswers();steps.add(new Step.StartWorkload());actions.add(new Open("group"));actions.add(new Open("txn"));
        at(actions,steps,"initial",topology("initial",topic,group));
        actions.add(new GroupExchange("group",GroupOperation.DISCOVER,OptionalLong.empty(),false,20000,"initial"));wire.group(ActionRef.generated(actions.size()),0);
        for(var op:List.of(GroupOperation.JOIN_PHASE_ONE,GroupOperation.JOIN,GroupOperation.SYNC)){actions.add(new GroupExchange("group",op,OptionalLong.empty(),false,20000,""));wire.group(ActionRef.generated(actions.size()),op==GroupOperation.JOIN_PHASE_ONE?79:0);}
        actions.add(new TransactionExchange("txn",TransactionOperation.DISCOVER,"",Optional.empty(),0,20000));wire.transaction(ActionRef.generated(actions.size()),0);
        actions.add(new TransactionExchange("txn",TransactionOperation.INIT,"",Optional.empty(),0,20000,OptionalInt.of(1),OptionalInt.of(30000)));wire.transaction(ActionRef.generated(actions.size()),0);
        actions.add(new StageTransactionalOffset("txn","group",6,20000));answers.offsetStaged(ActionRef.generated(actions.size()));
        at(actions,steps,"pending",topology("pending",topic,group));
        actions.add(new StableOffsetFetch("group",20000,false));answers.stableOffset(ActionRef.generated(actions.size()),88,OptionalLong.empty());
        at(actions,steps,"unstable",topology("unstable",topic,group));
        actions.add(new TransactionExchange("txn",TransactionOperation.END,"",Optional.of(true),0,20000,OptionalInt.of(1)));wire.transaction(ActionRef.generated(actions.size()),0);
        actions.add(new StableOffsetFetch("group",15000,true));answers.stableOffset(ActionRef.generated(actions.size()),0,OptionalLong.of(6));
        at(actions,steps,"stable",topology("stable",topic,group),new Step.Witness("committed",new StateRequest(new StateQuery.CommittedOffsets(group,Set.of(p)),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED));
        actions.add(new Close("txn"));actions.add(new Close("group"));steps.add(new Step.AwaitWorkload());
        var first=new GroupTrafficOracle(group,"pending","unstable",List.of(new GroupTrafficOracle.Expected(9,1,1,"initial",Set.of(88)),new GroupTrafficOracle.Expected(10,0,0,"",Set.of())),List.of(9),false);
        var recovered=new GroupTrafficOracle(group,"unstable","stable",List.of(new GroupTrafficOracle.Expected(9,1,Integer.MAX_VALUE,"initial",Set.of(0,88)),new GroupTrafficOracle.Expected(10,0,0,"",Set.of())),List.of(),false);
        List<Assertion> assertions=wire.with(first,recovered,new StateInvariantOracle("transactionally committed offset",List.of(new StateInvariant.CommittedOffset("committed",p,Comparison.EXACTLY,6))));
        answers.oracle().ifPresent(assertions::add);
        var scenario=new Scenario(id,new ClusterSpecification(2,List.of(new TopicSpec(topic,1)),KafkaTarget.of(3,7)),Set.of(),steps,assertions,Duration.ofMinutes(4));
        String description="A genuinely pending transactional offset returns UNSTABLE_OFFSET_COMMIT to a RequireStable OffsetFetch on the original group connection; after EndTxn the offset becomes stable without rediscovery.";
        return new Catalogue.Entry(id,"1",description,scenario,List.of(TOPIC),Map.of("topic",topic),topic,group,List.of(description),Optional.of(PlanBuilder.generated(topic,List.of(Actor.classicGroupWire("group",group),Actor.classicTransactionWire("txn",txn)),actions)));
    }
    private static void at(List<Action> a,List<Step> s,String n,Step... w){a.add(new Checkpoint(n));s.add(new Step.AwaitWorkloadCheckpoint(n));s.addAll(List.of(w));s.add(new Step.ResumeWorkload(n));}
    private static Step.Witness topology(String n,String topic,String group){return new Step.Witness(n,new StateRequest(new StateQuery.Topology(Set.of(topic),Set.of(group)),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED);}
}
