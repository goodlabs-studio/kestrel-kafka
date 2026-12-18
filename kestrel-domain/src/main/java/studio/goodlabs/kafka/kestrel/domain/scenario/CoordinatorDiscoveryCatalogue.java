// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;

import studio.goodlabs.kafka.kestrel.domain.kafka.CoordinatorKind;
import studio.goodlabs.kafka.kestrel.domain.kafka.CoordinatorKey;
import studio.goodlabs.kafka.kestrel.domain.kafka.CoordinatorRoute;

import java.time.Duration;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.assertion.*;
import studio.goodlabs.kafka.kestrel.domain.cluster.*;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.state.*;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;

final class CoordinatorDiscoveryCatalogue {
    static final String ID="transaction.coordinator-discovery";
    private static final Fragment.Parameter TOPIC=Fragment.Parameter.string("topic","[A-Za-z][A-Za-z0-9_-]{0,63}",Optional.of("orders"));
    static Catalogue.Entry instantiate(String id,Map<String,String> args){
        String topic=Fragment.binding(List.of(TOPIC),args).apply("${topic}"),txn="txn-"+topic;
        var plan=new PlanBuilder();var steps=new ArrayList<Step>();var assertions=new ArrayList<Assertion>();
        steps.add(new Step.StartWorkload());
        plan.operation(new Open("seed"));plan.operation(new Metadata("seed"));
        plan.operation(new Produce("seed",java.util.stream.IntStream.range(0,10).mapToObj(i->new ActorWorkload.Record(new Fixed(0),"r"+i)).toList(),45000));
        plan.operation(new Close("seed"));plan.operation(new Open("probe"));
        at(plan,steps,"before",topology("before",txn));
        var keys=List.of(new CoordinatorKey(txn,0));var first=plan.operation(new LookupCoordinator("probe",CoordinatorKind.TRANSACTION,3,keyNames(keys),true,20000));
        at(plan,steps,"lookup",topology("lookup",txn));
        assertions.add(new CoordinatorLookupOracle("probe",first.ref(),"before","lookup",CoordinatorKind.TRANSACTION,3,keys,Optional.empty()));
        init(plan,steps,assertions,txn,first,CoordinatorRoute.ADVERTISED,0,"lookup","correct");
        init(plan,steps,assertions,txn,first,CoordinatorRoute.OTHER,16,"correct","wrong");
        at(plan,steps,"moved",new Step.Mutate(ClusterMutation.MoveTransactionCoordinator.of(txn),Step.MutationTiming.QUIESCENT),topology("moved",txn));
        assertions.add(StateFacts.transactionCoordinatorMoved(txn,"wrong","moved"));
        var second=plan.operation(new LookupCoordinator("probe",CoordinatorKind.TRANSACTION,3,keyNames(keys),true,20000));
        at(plan,steps,"rediscovered",topology("rediscovered",txn));
        assertions.add(new CoordinatorLookupOracle("probe",second.ref(),"moved","rediscovered",CoordinatorKind.TRANSACTION,3,keys,Optional.empty()));
        init(plan,steps,assertions,txn,second,CoordinatorRoute.ADVERTISED,0,"rediscovered","after");
        plan.operation(new Close("probe"));steps.add(new Step.AwaitWorkload());
        var scenario=new Scenario(id,new ClusterSpecification(2,List.of(new TopicSpec(topic,1)),KafkaTarget.of(3,7)),Set.of(),steps,assertions,Duration.ofMinutes(5));
        String description="Exact FindCoordinator v3 uses the transaction namespace, retains one bootstrap connection, binds the advertised endpoint, and sends InitProducerID v1 to the correct and deliberately wrong brokers. Independent placement and correlated backend answers establish the refusal and a fresh successful route after actual coordinator movement.";
        return new Catalogue.Entry(id,"1",description,scenario,List.of(TOPIC),Map.of("topic",topic),topic,"",List.of(description),Optional.of(plan.build(topic,List.of(Actor.producer("seed",1),Actor.wire("probe")))));
    }
    private static void init(PlanBuilder a,List<Step> s,List<Assertion> verdicts,String txn,Operation lookup,CoordinatorRoute route,int error,String before,String after){
        var init=a.operation(new InitAtCoordinator("probe",lookup.ref(),txn,route,20000));
        at(a,s,after,topology(after,txn));verdicts.add(new CoordinatorInitOracle("probe",init.ref(),before,after,lookup.ref(),txn,route,error));
    }
    private static void at(PlanBuilder a,List<Step> s,String name,Step... inside){a.operation(new Checkpoint(name));s.add(new Step.AwaitWorkloadCheckpoint(name));s.addAll(List.of(inside));s.add(new Step.ResumeWorkload(name));}
    private static Step.Witness topology(String name,String txn){return new Step.Witness(name,new StateRequest(new StateQuery.Topology(Set.of(),Set.of(),Set.of(txn)),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED);}
}
