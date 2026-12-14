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

final class FetchLeaderCatalogue {
    static final String FRESH="fetch.successor-fresh-session", HELD="fetch.held-response-leader-move";
    static final List<String> IDS=List.of(FRESH,HELD);
    private static final Fragment.Parameter TOPIC=Fragment.Parameter.string("topic","[A-Za-z][A-Za-z0-9_-]{0,63}",Optional.of("orders"));
    static Catalogue.Entry instantiate(String id,Map<String,String> args){
        if(!IDS.contains(id))throw new IllegalArgumentException("unknown Fetch leader recipe");
        boolean held=id.equals(HELD); String topic=Fragment.binding(List.of(TOPIC),args).apply("${topic}");
        var p=new TopicPartition(topic,0); var rule=new RuleId("old-fetch-held");
        var actions=new ArrayList<Action>(); var steps=new ArrayList<Step>(); var assertions=new ArrayList<Assertion>();var answers=new ActionAnswers();
        steps.add(new Step.Mutate(new ClusterMutation.MoveLeader(p,new BrokerId(0)))); steps.add(new Step.StartWorkload());
        actions.add(new Open("writer"));
        actions.add(new Produce("writer",List.of(new ActorWorkload.Record(new Fixed(0),held?"seed":"r0"))));
        if(held) actions.add(new Open("reader")); else actions.add(new OpenDirectConsumer("reader",List.of(new DirectPartition(0,0)),ResetPolicy.EARLIEST,0));
        actions.add(new PollRecords("reader",1,held?45000:30000));answers.delivered(ActionRef.generated(actions.size()),List.of(ActionAnswers.at(0,0,held?"seed":"r0")));
        if(held){actions.add(new Produce("writer",List.of(new ActorWorkload.Record(new Fixed(0),"more"))));actions.add(new PollRecords("reader",1,45000));answers.delivered(ActionRef.generated(actions.size()),List.of(ActionAnswers.at(0,1,"more")));}
        actions.add(new Checkpoint("established"));
        steps.add(new Step.AwaitWorkloadCheckpoint("established",Step.CheckpointMode.LIVE_CONTROL_LANE));
        steps.add(new Step.AwaitIncrementalFetch(0,Duration.ofSeconds(45)));
        if(held){
            var selector=new RequestSelector(KafkaApiKey.of(1),Optional.empty(),Optional.empty(),Optional.empty(),new Occurrence(1,OccurrenceScope.CLUSTER)).onBroker(0);
            steps.add(new Step.Inject(new FaultRule(rule,selector,RequestPhase.BEFORE_SEND,new RuleAction.WithholdResponse())));
            steps.add(new Step.AwaitHold(rule,Optional.of(Duration.ofSeconds(20))));
        }
        steps.add(topology("before",topic));
        steps.add(new Step.Mutate(new ClusterMutation.MoveLeader(p,new BrokerId(1)),Step.MutationTiming.DURING_WORKLOAD));
        steps.add(topology("after",topic));
        if(held)steps.add(new Step.ReleaseHold(rule));
        steps.add(new Step.ResumeWorkload("established"));
        if(held){
            // Poll the original reader while the host independently waits for successor traffic. Keep it alive at the following checkpoint.
            actions.add(new PollNative("reader",PollMode.ONE_CALL,"",true,5000));answers.pollUnrestricted(ActionRef.generated(actions.size()));
            steps.add(new Step.AwaitIncrementalFetch(1,Duration.ofSeconds(45)));
            actions.add(new Checkpoint("recovered"));steps.add(new Step.AwaitWorkloadCheckpoint("recovered",Step.CheckpointMode.LIVE_CONTROL_LANE));steps.add(new Step.ResumeWorkload("recovered"));
        }else{
            actions.add(new Produce("writer",List.of(new ActorWorkload.Record(new Fixed(0),"r1"))));
            actions.add(new PollNative("reader",PollMode.CONTAINS_VALUE,"r1",true,15000));answers.pollContains(ActionRef.generated(actions.size()),"r1");
        }
        actions.add(new Close("reader")); actions.add(new Close("writer")); steps.add(new Step.AwaitWorkload());
        steps.add(new Step.Witness("durable",new StateRequest(new StateQuery.LogRead(p,16,ReadIsolation.READ_UNCOMMITTED),ConsistencyGuarantee.UNORDERED),Step.WitnessTiming.AFTER_WORKLOAD));
        assertions.add(new LogValuesOracle("durable",p,held?List.of("seed","more"):List.of("r0","r1"),Set.of()));
        assertions.add(new FetchLeaderTransitionOracle(p,0,1,"before","after",!held,held?Optional.of(rule):Optional.empty()));
        if(held)assertions.add(new FaultAppliedAssertion(rule,1));
        answers.oracle().ifPresent(assertions::add);
        var scenario=new Scenario(id,new ClusterSpecification(2,List.of(new TopicSpec(topic,1)),KafkaTarget.of(3,7)),Set.of(),steps,assertions,Duration.ofMinutes(5));
        String description=held?"A genuine incremental Fetch response is withheld on the old leader, leadership changes, the response is released, and the original native subscriber sends Fetch to the successor after release.":"A native direct reader with an established incremental session follows a leader change and receives the new record within fifteen seconds; the successor's first Fetch starts with session ID and epoch zero.";
        var writer=held?Actor.idempotentProducer("writer"):Actor.producer("writer",1);
        return new Catalogue.Entry(id,"1",description,scenario,List.of(TOPIC),Map.of("topic",topic),topic,"",List.of(description),Optional.of(PlanBuilder.generated(topic,List.of(writer,held?Actor.subscribedConsumer("reader"):Actor.directConsumer("reader")),actions)));
    }
    private static Step.Witness topology(String name,String topic){return new Step.Witness(name,new StateRequest(new StateQuery.Topology(Set.of(topic),Set.of()),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED);}
}
