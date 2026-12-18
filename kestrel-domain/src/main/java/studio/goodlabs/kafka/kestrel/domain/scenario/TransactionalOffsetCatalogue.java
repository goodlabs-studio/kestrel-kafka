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
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.TransactionOperation.*;
final class TransactionalOffsetCatalogue {
    static final String ID="consumer.transactional-offset-stability";
    private static final Fragment.Parameter TOPIC=Fragment.Parameter.string("topic","[A-Za-z][A-Za-z0-9_-]{0,63}",Optional.of("orders"));
    static Catalogue.Entry instantiate(String id,Map<String,String> args){
        String topic=Fragment.binding(List.of(TOPIC),args).apply("${topic}"),group="group-"+topic,txn="txn-"+topic;
        var p=new TopicPartition(topic,0);var plan=new PlanBuilder();var steps=new ArrayList<Step>();
        steps.add(new Step.StartWorkload());plan.operation(new Open("group"));plan.operation(new Open("txn"));
        at(plan,steps,"initial",topology("initial",topic,group));
        plan.operation(new GroupExchange("group",GroupOperation.DISCOVER,OptionalLong.empty(),false,20000,"initial")).expecting(Expect.wireError(ActorWireReport.Kind.GROUP,0));
        for(var op:List.of(GroupOperation.JOIN_PHASE_ONE,GroupOperation.JOIN,GroupOperation.SYNC)){plan.operation(new GroupExchange("group",op,OptionalLong.empty(),false,20000,"")).expecting(Expect.wireError(ActorWireReport.Kind.GROUP,op==GroupOperation.JOIN_PHASE_ONE?79:0));}
        plan.operation(new TransactionExchange("txn",TransactionOperation.DISCOVER,"",Optional.empty(),0,20000)).expecting(Expect.wireError(ActorWireReport.Kind.TRANSACTION,0));
        plan.operation(new TransactionExchange("txn",TransactionOperation.INIT,"",Optional.empty(),0,20000,OptionalInt.of(1),OptionalInt.of(30000))).expecting(Expect.wireError(ActorWireReport.Kind.TRANSACTION,0));
        plan.operation(new StageTransactionalOffset("txn","group",6,20000)).expecting(Expect.offsetStaged());
        at(plan,steps,"pending",topology("pending",topic,group));
        plan.operation(new StableOffsetFetch("group",20000,false)).expecting(Expect.stableOffset(88,OptionalLong.empty()));
        at(plan,steps,"unstable",topology("unstable",topic,group));
        plan.operation(new TransactionExchange("txn",TransactionOperation.END,"",Optional.of(true),0,20000,OptionalInt.of(1))).expecting(Expect.wireError(ActorWireReport.Kind.TRANSACTION,0));
        plan.operation(new StableOffsetFetch("group",15000,true)).expecting(Expect.stableOffset(0,OptionalLong.of(6)));
        at(plan,steps,"stable",topology("stable",topic,group),new Step.Witness("committed",new StateRequest(new StateQuery.CommittedOffsets(group,Set.of(p)),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED));
        plan.operation(new Close("txn"));plan.operation(new Close("group"));steps.add(new Step.AwaitWorkload());
        var first=new GroupTrafficOracle(group,"pending","unstable",List.of(new GroupTrafficOracle.Expected(9,1,1,"initial",Set.of(88)),new GroupTrafficOracle.Expected(10,0,0,"",Set.of())),List.of(9),false);
        var recovered=new GroupTrafficOracle(group,"unstable","stable",List.of(new GroupTrafficOracle.Expected(9,1,Integer.MAX_VALUE,"initial",Set.of(0,88)),new GroupTrafficOracle.Expected(10,0,0,"",Set.of())),List.of(),false);
        var compiled=plan.assertions(topic);
        List<Assertion> assertions=new ArrayList<>(List.of(first,recovered,new StateInvariantOracle("transactionally committed offset",List.of(new StateInvariant.CommittedOffset("committed",p,Comparison.EXACTLY,6)))));
        compiled.wire().ifPresent(assertions::add);compiled.answers().ifPresent(assertions::add);
        var scenario=new Scenario(id,new ClusterSpecification(2,List.of(new TopicSpec(topic,1)),KafkaTarget.of(3,7)),Set.of(),steps,assertions,Duration.ofMinutes(4));
        String description="A genuinely pending transactional offset returns UNSTABLE_OFFSET_COMMIT to a RequireStable OffsetFetch on the original group connection; after EndTxn the offset becomes stable without rediscovery.";
        return new Catalogue.Entry(id,"1",description,scenario,List.of(TOPIC),Map.of("topic",topic),topic,group,List.of(description),Optional.of(plan.build(topic,List.of(Actor.classicGroupWire("group",group),Actor.classicTransactionWire("txn",txn)))));
    }
    private static void at(PlanBuilder a,List<Step> s,String n,Step... w){a.operation(new Checkpoint(n));s.add(new Step.AwaitWorkloadCheckpoint(n));s.addAll(List.of(w));s.add(new Step.ResumeWorkload(n));}
    private static Step.Witness topology(String n,String topic,String group){return new Step.Witness(n,new StateRequest(new StateQuery.Topology(Set.of(topic),Set.of(group)),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED);}
}
