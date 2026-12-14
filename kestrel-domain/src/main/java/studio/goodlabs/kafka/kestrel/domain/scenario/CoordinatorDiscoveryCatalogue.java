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
        var actions=new ArrayList<Action>();var steps=new ArrayList<Step>();var assertions=new ArrayList<Assertion>();
        steps.add(new Step.StartWorkload());
        actions.add(new Open("seed"));actions.add(new Metadata("seed"));
        actions.add(new Produce("seed",java.util.stream.IntStream.range(0,10).mapToObj(i->new ActorWorkload.Record(new Fixed(0),"r"+i)).toList(),45000));
        actions.add(new Close("seed"));actions.add(new Open("probe"));
        at(actions,steps,"before",topology("before",txn));
        var keys=List.of(new CoordinatorKey(txn,0));int first=actions.size()+1;
        actions.add(new LookupCoordinator("probe",CoordinatorKind.TRANSACTION,3,keyNames(keys),true,20000));
        at(actions,steps,"lookup",topology("lookup",txn));
        assertions.add(new CoordinatorLookupOracle("probe",ActionRef.generated(first),"before","lookup",CoordinatorKind.TRANSACTION,3,keys,Optional.empty()));
        init(actions,steps,assertions,txn,first,CoordinatorRoute.ADVERTISED,0,"lookup","correct");
        init(actions,steps,assertions,txn,first,CoordinatorRoute.OTHER,16,"correct","wrong");
        at(actions,steps,"moved",new Step.Mutate(ClusterMutation.MoveTransactionCoordinator.of(txn),Step.MutationTiming.QUIESCENT),topology("moved",txn));
        assertions.add(StateFacts.transactionCoordinatorMoved(txn,"wrong","moved"));
        int second=actions.size()+1;actions.add(new LookupCoordinator("probe",CoordinatorKind.TRANSACTION,3,keyNames(keys),true,20000));
        at(actions,steps,"rediscovered",topology("rediscovered",txn));
        assertions.add(new CoordinatorLookupOracle("probe",ActionRef.generated(second),"moved","rediscovered",CoordinatorKind.TRANSACTION,3,keys,Optional.empty()));
        init(actions,steps,assertions,txn,second,CoordinatorRoute.ADVERTISED,0,"rediscovered","after");
        actions.add(new Close("probe"));steps.add(new Step.AwaitWorkload());
        var scenario=new Scenario(id,new ClusterSpecification(2,List.of(new TopicSpec(topic,1)),KafkaTarget.of(3,7)),Set.of(),steps,assertions,Duration.ofMinutes(5));
        String description="Exact FindCoordinator v3 uses the transaction namespace, retains one bootstrap connection, binds the advertised endpoint, and sends InitProducerID v1 to the correct and deliberately wrong brokers. Independent placement and correlated backend answers establish the refusal and a fresh successful route after actual coordinator movement.";
        return new Catalogue.Entry(id,"1",description,scenario,List.of(TOPIC),Map.of("topic",topic),topic,"",List.of(description),Optional.of(PlanBuilder.generated(topic,List.of(Actor.producer("seed",1),Actor.wire("probe")),actions)));
    }
    private static void init(List<Action> a,List<Step> s,List<Assertion> verdicts,String txn,int lookup,CoordinatorRoute route,int error,String before,String after){
        int ordinal=a.size()+1;a.add(new InitAtCoordinator("probe",ActionRef.generated(lookup),txn,route,20000));
        at(a,s,after,topology(after,txn));verdicts.add(new CoordinatorInitOracle("probe",ActionRef.generated(ordinal),before,after,ActionRef.generated(lookup),txn,route,error));
    }
    private static void at(List<Action> a,List<Step> s,String name,Step... inside){a.add(new Checkpoint(name));s.add(new Step.AwaitWorkloadCheckpoint(name));s.addAll(List.of(inside));s.add(new Step.ResumeWorkload(name));}
    private static Step.Witness topology(String name,String txn){return new Step.Witness(name,new StateRequest(new StateQuery.Topology(Set.of(),Set.of(),Set.of(txn)),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED);}
}
