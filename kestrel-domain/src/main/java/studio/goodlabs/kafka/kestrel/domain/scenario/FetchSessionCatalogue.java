// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package studio.goodlabs.kafka.kestrel.domain.scenario;

import studio.goodlabs.kafka.kestrel.domain.assertion.ActionAnswerOracle;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import java.time.Duration;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.assertion.*;
import studio.goodlabs.kafka.kestrel.domain.cluster.*;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.fault.*;
import studio.goodlabs.kafka.kestrel.domain.kafka.*;
import studio.goodlabs.kafka.kestrel.domain.state.*;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;

/** One native subscription, with session evidence from the Kafka data plane. */
final class FetchSessionCatalogue {
    static final String REUSE="fetch.session-reuse", NOT_FOUND="fetch.session-id-recovery", EPOCH="fetch.session-epoch-recovery", TOPIC_ID="fetch.session-topic-id-recovery";
    static final List<String> IDS=List.of(REUSE,NOT_FOUND,EPOCH,TOPIC_ID);
    private static final Fragment.Parameter TOPIC=Fragment.Parameter.string("topic","[A-Za-z][A-Za-z0-9_-]{0,63}",Optional.of("orders"));
    static Catalogue.Entry instantiate(String id,Map<String,String> args) {
        String topic=Fragment.binding(List.of(TOPIC),args).apply("${topic}");
        var p=new TopicPartition(topic,0);
        int code=switch(id){case REUSE->0;case NOT_FOUND->70;case EPOCH->71;case TOPIC_ID->106;default->throw new IllegalArgumentException("unknown Fetch session recipe");};
        List<String> first=code==0?List.of("fs-1","fs-2"):List.of("before");
        List<String> second=code==0?List.of("fs-3","fs-4"):List.of("after");
        List<String> all=new ArrayList<>(first);all.addAll(second);
        var actions=new ArrayList<Action>();var steps=new ArrayList<Step>();var assertions=new ArrayList<Assertion>();var answers=new ActionAnswers();
        var rule=new RuleId("session-error");
        steps.add(new Step.Mutate(new ClusterMutation.MoveLeader(p,new BrokerId(0))));
        steps.add(new Step.StartWorkload());
        actions.add(new Open("writer"));
        for(var value:first) actions.add(new Produce("writer",List.of(new ActorWorkload.Record(new Fixed(0),value))));
        actions.add(new Open("reader"));
        actions.add(new PollRecords("reader",first.size(),45000));answers.delivered(ActionRef.generated(actions.size()),records(first,0));
        actions.add(new Checkpoint("established"));
        steps.add(new Step.AwaitWorkloadCheckpoint("established",Step.CheckpointMode.LIVE_CONTROL_LANE));
        steps.add(new Step.AwaitIncrementalFetch(0,Duration.ofSeconds(45)));
        if(code!=0) {
            var selector=new RequestSelector(KafkaApiKey.of(1),Optional.empty(),Optional.empty(),Optional.empty(),new Occurrence(1,OccurrenceScope.CLUSTER)).onBroker(0).includingPending();
            steps.add(new Step.Inject(new FaultRule(rule,selector,RequestPhase.BEFORE_APPLY,new RuleAction.ReturnError(KafkaErrorCode.of(code)))));
        }
        steps.add(new Step.ResumeWorkload("established"));
        for(var value:second) actions.add(new Produce("writer",List.of(new ActorWorkload.Record(new Fixed(0),value))));
        if(code!=0){
            actions.add(new Checkpoint("produced"));
            steps.add(new Step.AwaitWorkloadCheckpoint("produced",Step.CheckpointMode.LIVE_CONTROL_LANE));
            steps.add(new Step.AwaitFaultApplied(rule,Duration.ofSeconds(30)));
            steps.add(new Step.ResumeWorkload("produced"));
            actions.add(new PollNative("reader",PollMode.CONTAINS_VALUE,"after",true,60000));answers.pollContains(ActionRef.generated(actions.size()),"after");
        } else {actions.add(new PollRecords("reader",second.size(),45000));answers.delivered(ActionRef.generated(actions.size()),records(second,first.size()));}
        actions.add(new Close("reader"));actions.add(new Close("writer"));
        steps.add(new Step.AwaitWorkload());
        steps.add(new Step.Witness("durable",new StateRequest(new StateQuery.LogRead(p,16,ReadIsolation.READ_UNCOMMITTED),ConsistencyGuarantee.UNORDERED),Step.WitnessTiming.AFTER_WORKLOAD));
        assertions.add(new LogValuesOracle("durable",p,all,Set.of()));
        assertions.add(new FetchSessionOracle(0,code==0?Optional.empty():Optional.of(rule),code==0?OptionalInt.empty():OptionalInt.of(code)));
        answers.oracle().ifPresent(assertions::add);
        var scenario=new Scenario(id,new ClusterSpecification(2,List.of(new TopicSpec(topic,1)),KafkaTarget.of(3,7)),Set.of(),steps,assertions,Duration.ofMinutes(5));
        String description=code==0?"One native subscriber establishes and reuses a Fetch session on the partition leader, consumes both ordered record batches, and agrees with the independent log.":"One native subscriber establishes an incremental Fetch session before arming a single pending-eligible top-level error "+code+". A correlated applied error and fresh session on the same leader precede the successful verdict; the same consumer receives the post-error record and the independent log is exact.";
        return new Catalogue.Entry(id,"1",description,scenario,List.of(TOPIC),Map.of("topic",topic),topic,"",List.of(description),Optional.of(PlanBuilder.generated(topic,List.of(Actor.idempotentProducer("writer"),Actor.subscribedConsumer("reader")),actions)));
    }
    private static List<ActionAnswerOracle.DeliveredRecord> records(List<String> values,int start){return ActionAnswers.run(0,start,values);}
}
