// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package studio.goodlabs.kafka.kestrel.domain.scenario;

import java.time.Duration;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.assertion.*;
import studio.goodlabs.kafka.kestrel.domain.cluster.*;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.fault.*;
import studio.goodlabs.kafka.kestrel.domain.kafka.*;
import studio.goodlabs.kafka.kestrel.domain.state.*;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;
import static studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation.READ_COMMITTED;

/** KIP-890: a refused transaction is explicitly aborted on the same native producer. */
final class AbortableTransactionCatalogue {
    static final String PRODUCE="transaction.abortable-produce-recovery", END="transaction.abortable-end-recovery";
    static final List<String> IDS=List.of(PRODUCE,END);
    private static final Fragment.Parameter TOPIC=Fragment.Parameter.string("topic","[A-Za-z][A-Za-z0-9_-]{0,63}",Optional.of("orders"));
    static Catalogue.Entry instantiate(String id,Map<String,String> args) {
        String topic=Fragment.binding(List.of(TOPIC),args).apply("${topic}"), txn="txn-"+topic;
        boolean produce=id.equals(PRODUCE);
        if(!produce && !id.equals(END)) throw new IllegalArgumentException("unknown abortable transaction recipe");
        var p=new TopicPartition(topic,0); var rule=new RuleId("abortable"); var api=KafkaApiKey.of(produce?0:26);
        var actions=new ArrayList<Action>(); var steps=new ArrayList<Step>(); var assertions=new ArrayList<Assertion>(); var answers=new ActionAnswers(); var reads=new ReadExpectations();
        steps.add(new Step.Mutate(new ClusterMutation.MoveLeader(p,new BrokerId(0))));
        steps.add(new Step.StartWorkload());
        actions.add(new FinalizedFeature("transaction.version",20000));answers.featureLevel(ActionRef.generated(actions.size()),2);
        actions.add(new Open("writer")); actions.add(new BeginTransaction("writer"));
        actions.add(write("warm")); actions.add(new EndTransaction("writer",true,60000,0));
        var selector=produce?RequestSelector.of(api,topic,0,new Occurrence(1,OccurrenceScope.CLUSTER)):
                new RequestSelector(api,Optional.empty(),Optional.empty(),new Occurrence(1,OccurrenceScope.CLUSTER));
        at(actions,steps,"routing-before",offset("before",p),topology("leader-before",topic),
                new Step.Inject(new FaultRule(rule,selector,RequestPhase.BEFORE_APPLY,new RuleAction.ReturnError(KafkaErrorCode.of(120)))));
        actions.add(new BeginTransaction("writer"));
        if(produce) { actions.add(new ProduceAttempt("writer",new ActorWorkload.Record(new Fixed(0),"doomed"),45000,0,topic));answers.outcome(ActionRef.generated(actions.size()),ActionAnswerOracle.AttemptOutcome.ERROR_CODES,Set.of(120)); }
        else { actions.add(write("doomed")); actions.add(new CommitAttempt("writer",60000));answers.commitRefused(ActionRef.generated(actions.size()),120); }
        steps.add(new Step.AwaitFaultApplied(rule,Duration.ofSeconds(10)));
        at(actions,steps,"refused",offset("refused",p));
        actions.add(new EndTransaction("writer",false,60000,0));
        at(actions,steps,"aborted",log("aborted-log",p));
        actions.add(new ReadValuesWindow(0,READ_COMMITTED,4000));reads.window(ActionRef.generated(actions.size()),READ_COMMITTED,"",0,List.of("warm"));
        actions.add(new BeginTransaction("writer")); actions.add(write("next")); actions.add(new EndTransaction("writer",true,60000,0));
        at(actions,steps,"routing-after",offset("recovered",p),topology("leader-after",topic),log("committed-log",p));
        actions.add(new ReadValuesWindow(0,READ_COMMITTED,20000));reads.window(ActionRef.generated(actions.size()),READ_COMMITTED,"",0,List.of("warm","next"));
        actions.add(new Close("writer")); steps.add(new Step.AwaitWorkload());
        assertions.add(new FaultAppliedAssertion(rule,1));
        assertions.add(new TransactionRequestOracle(api,txn,produce?Optional.empty():Optional.of(true),"before",1,Integer.MAX_VALUE,Optional.of(rule),1,"refused",OptionalInt.of(120)));
        // The pinned native client (transaction.version 2) aborts an EndTxn-refused transaction locally and recovers by bumping its epoch with InitProducerID,
        // so no EndTxn(abort) request exists to observe; the epoch bump on the same transactional id is the attributable backend evidence of the abort.
        if(!produce) assertions.add(new TransactionRequestOracle(KafkaApiKey.of(22),txn,Optional.empty(),"refused",1,Integer.MAX_VALUE,Optional.empty(),0,"recovered"));
        assertions.add(new CountOracle(KafkaApiKey.of(10),CountOracle.Target.REQUESTS,Comparison.EXACTLY,0,"before","recovered"));
        assertions.add(new PartitionTrafficOracle(KafkaApiKey.of(0),p,"before","recovered",2,Integer.MAX_VALUE,OptionalInt.of(0),true,produce?Set.of(0,120):Set.of(0)));
        assertions.add(new StateInvariantOracle("unchanged leader",List.of(new StateInvariant.LeaderIs("leader-before",p,0),new StateInvariant.LeaderIs("leader-after",p,0))));
        assertions.add(new LogValuesOracle("aborted-log",p,List.of("warm"),Set.of()));
        assertions.add(new LogValuesOracle("committed-log",p,List.of("warm","next"),Set.of()));
        String description="KIP-890 "+(produce?"Produce":"EndTxn")+" returns TRANSACTION_ABORTABLE before apply. The same native producer explicitly aborts, commits its next transaction and retains its leader and coordinator routes; independent read_committed logs and optional product counter overlays establish the verdict.";
        reads.oracle(topic).ifPresent(assertions::add);
        answers.oracle().ifPresent(assertions::add);
        var scenario=new Scenario(id,new ClusterSpecification(2,List.of(new TopicSpec(topic,1)),KafkaTarget.of(4,1)),Set.of(),steps,assertions,Duration.ofMinutes(2));
        return new Catalogue.Entry(id,"1",description,scenario,List.of(TOPIC),Map.of("topic",topic),topic,"",List.of(description),Optional.of(PlanBuilder.generated(topic,List.of(Actor.transactionalProducer("writer",txn)),actions,List.of("routing-before","routing-after"))));
    }
    private static Produce write(String value) {return new Produce("writer",List.of(new ActorWorkload.Record(new Fixed(0),value)),45000);}
    private static void at(List<Action> actions,List<Step> steps,String name,Step... inside) {actions.add(new Checkpoint(name));steps.add(new Step.AwaitWorkloadCheckpoint(name));steps.addAll(List.of(inside));steps.add(new Step.ResumeWorkload(name));}
    private static Step.Witness offset(String name,TopicPartition p) {return new Step.Witness(name,new StateRequest(new StateQuery.PartitionOffsets(Set.of(p)),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED);}
    private static Step.Witness topology(String name,String topic) {return new Step.Witness(name,new StateRequest(StateQuery.Topology.ofTopics(topic),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED);}
    private static Step.Witness log(String name,TopicPartition p) {return new Step.Witness(name,new StateRequest(new StateQuery.LogRead(p,32,READ_COMMITTED),ConsistencyGuarantee.UNORDERED),Step.WitnessTiming.WHEN_REACHED);}
}
