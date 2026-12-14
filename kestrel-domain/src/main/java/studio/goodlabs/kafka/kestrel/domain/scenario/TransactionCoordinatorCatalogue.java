// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package studio.goodlabs.kafka.kestrel.domain.scenario;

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
import static studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation.READ_COMMITTED;

final class TransactionCoordinatorCatalogue {
    static final String ID="transaction.classic-coordinator-move";
    private static final Fragment.Parameter TOPIC=Fragment.Parameter.string("topic","[A-Za-z][A-Za-z0-9_-]{0,63}",Optional.of("orders"));
    static Catalogue.Entry instantiate(String id,Map<String,String> args){
        String topic=Fragment.binding(List.of(TOPIC),args).apply("${topic}"),other=topic+"-second",txn="txn-"+topic;
        var p=new TopicPartition(topic,0);var q=new TopicPartition(other,0);var rule=new RuleId("move-transaction-coordinator");
        var answers=new ActionAnswers();var reads=new ReadExpectations();var actions=new ArrayList<Action>();var steps=new ArrayList<Step>();
        steps.add(new Step.StartWorkload());actions.add(new Open("writer"));actions.add(new Metadata("writer"));actions.add(new BeginTransaction("writer"));
        at(actions,steps,"before",topology("before",txn),new Step.Inject(new FaultRule(rule,new RequestSelector(KafkaApiKey.of(24),Optional.empty(),Optional.empty(),new Occurrence(1,OccurrenceScope.CLUSTER)),RequestPhase.BEFORE_APPLY,new RuleAction.ApplyMutation(ClusterMutation.MoveTransactionCoordinator.of(txn)))));
        actions.add(new Produce("writer",List.of(new ActorWorkload.Record(new Fixed(0),"before-move")),90000));
        steps.add(new Step.AwaitFaultApplied(rule,Duration.ofSeconds(30)));
        at(actions,steps,"moved",topology("moved",txn));
        actions.add(new ProduceAttempt("writer",new ActorWorkload.Record(new Fixed(0),"after-move"),90000,0,other));answers.outcome(ActionRef.generated(actions.size()),ActionAnswerOracle.AttemptOutcome.SUCCESS,Set.of());
        actions.add(new EndTransaction("writer",true,60000,0));
        at(actions,steps,"done",topology("after",txn),log("first-log",p),log("second-log",q));
        actions.add(new ReadTopics(READ_COMMITTED,List.of(new TopicRead(topic,List.of(new ActorWorkload.ReadExtent(0,1))),new TopicRead(other,List.of(new ActorWorkload.ReadExtent(0,1)))),45000));reads.topics(ActionRef.generated(actions.size()),READ_COMMITTED,List.of(new studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadOracle.TopicPrefix(topic,ReadExpectations.records(List.of(new Catalogue.ExpectedRecord(0,0,null,"before-move")))),new studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadOracle.TopicPrefix(other,ReadExpectations.records(List.of(new Catalogue.ExpectedRecord(0,0,null,"after-move"))))));
        actions.add(new Close("writer"));steps.add(new Step.AwaitWorkload());
        List<Assertion> assertions=List.of(new FaultAppliedAssertion(rule,1),new TransactionCoordinatorRecoveryOracle(txn,"before","moved","after",rule),new LogValuesOracle("first-log",p,List.of("before-move"),Set.of()),new LogValuesOracle("second-log",q,List.of("after-move"),Set.of()));
        var judged=new ArrayList<>(assertions);answers.oracle().ifPresent(judged::add);reads.oracle(topic).ifPresent(judged::add);
        var scenario=new Scenario(id,new ClusterSpecification(2,List.of(new TopicSpec(topic,1),new TopicSpec(other,1)),KafkaTarget.of(3,7)),Set.of(),steps,judged,Duration.ofMinutes(5));
        String description="The first classic AddPartitionsToTxn triggers an actual transaction coordinator move. The same native producer enrols a second topic and commits through the successor. Correlated old NOT_COORDINATOR, successful successor enrollment and commit, independent exact logs and one native read-committed subscriber establish recovery.";
        return new Catalogue.Entry(id,"1",description,scenario,List.of(TOPIC),Map.of("topic",topic),topic,"",List.of(description),Optional.of(PlanBuilder.generated(topic,List.of(Actor.transactionalProducer("writer",txn)),actions)));
    }
    private static void at(List<Action> a,List<Step> s,String n,Step... inside){a.add(new Checkpoint(n));s.add(new Step.AwaitWorkloadCheckpoint(n));s.addAll(List.of(inside));s.add(new Step.ResumeWorkload(n));}
    private static Step.Witness topology(String n,String txn){return new Step.Witness(n,new StateRequest(new StateQuery.Topology(Set.of(),Set.of(),Set.of(txn)),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED);}
    private static Step.Witness log(String n,TopicPartition p){return new Step.Witness(n,StateRequest.unordered(new StateQuery.LogRead(p,32,READ_COMMITTED)),Step.WitnessTiming.WHEN_REACHED);}
}
