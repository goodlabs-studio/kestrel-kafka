// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import java.time.Duration;
import studio.goodlabs.kafka.kestrel.domain.identity.TopicRef;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.assertion.*;
import studio.goodlabs.kafka.kestrel.domain.cluster.*;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.kafka.*;
import studio.goodlabs.kafka.kestrel.domain.state.*;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;
import static studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation.READ_COMMITTED;

final class TransactionExpiryCatalogue {
    static final String ID="transaction.broker-timeout-recovery";
    private static final Fragment.Parameter TOPIC=Fragment.Parameter.string("topic","[A-Za-z][A-Za-z0-9_-]{0,63}",Optional.of("orders"));
    static Catalogue.Entry instantiate(String id,Map<String,String> args) {
        String topic=Fragment.binding(List.of(TOPIC),args).apply("${topic}"),txn="txn-"+topic;
        var p=new TopicPartition(topic,0);
        var plan=new PlanBuilder();
        plan.operation(new Open("expired"));plan.operation(new BeginTransaction("expired"));plan.operation(new Produce("expired",List.of(new ActorWorkload.Record(new Fixed(0),"late")),45000));
        plan.operation(new Checkpoint("open-transaction"));
        plan.operation(new CommitAttempt("expired",60000)).expecting(Expect.commitRefused());
        plan.operation(new NoCommittedRecords(0,4000)).expecting(Expect.nothingCommitted(TopicRef.primary(),0));
        plan.operation(new Checkpoint("invisible"));
        plan.operation(new Open("replacement"));plan.operation(new BeginTransaction("replacement"));plan.operation(new Produce("replacement",List.of(new ActorWorkload.Record(new Fixed(0),"after")),45000));
        plan.operation(new EndTransaction("replacement",true,60000,0));
        plan.operation(new ReadValuesWindow(0,READ_COMMITTED,4000)).expecting(Expect.window(READ_COMMITTED,"",0,List.of("after")));
        plan.operation(new Close("replacement"));plan.operation(new AbandonTransaction("expired",false,20000));
        var stated=plan.assertions(topic);
        var query=StateRequest.unordered(new StateQuery.TransactionState(txn));
        var steps=List.<Step>of(new Step.StartWorkload(),new Step.AwaitWorkloadCheckpoint("open-transaction"),new Step.Witness("ongoing",query,Step.WitnessTiming.WHEN_REACHED),
                new Step.AwaitTransactionExpiry("expired","ongoing",txn,2000,Duration.ofSeconds(60)),new Step.ResumeWorkload("open-transaction"),
                new Step.AwaitWorkloadCheckpoint("invisible"),log("aborted-log",p,Step.WitnessTiming.WHEN_REACHED),new Step.ResumeWorkload("invisible"),new Step.AwaitWorkload(),log("recovered-log",p,Step.WitnessTiming.AFTER_WORKLOAD));
        List<Assertion> assertions=List.of(new LogValuesOracle("aborted-log",p,List.of(),Set.of()),new LogValuesOracle("recovered-log",p,List.of("after"),Set.of()),
                stated.answers().orElseThrow(),stated.reads().orElseThrow());
        var scenario=new Scenario(id,new ClusterSpecification(2,List.of(new TopicSpec(topic,1)),KafkaTarget.of(3,7)),Set.of(),steps,assertions,Duration.ofMinutes(6));
        String description="An independently witnessed open two-second transaction expires on the broker before the original producer's commit is refused. No timed-out record is visible; a replacement with the same transactional ID commits successfully.";
        return new Catalogue.Entry(id,"1",description,scenario,List.of(TOPIC),Map.of("topic",topic),topic,"",List.of(description),Optional.of(plan.build(topic,List.of(Actor.timedTransactionalProducer("expired",txn,2000),Actor.transactionalProducer("replacement",txn)))));
    }
    private static Step.Witness log(String name,TopicPartition p,Step.WitnessTiming timing) {return new Step.Witness(name,StateRequest.unordered(new StateQuery.LogRead(p,32,READ_COMMITTED)),timing);}
}
