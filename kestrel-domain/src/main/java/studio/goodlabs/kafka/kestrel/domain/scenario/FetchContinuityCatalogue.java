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
final class FetchContinuityCatalogue {
    static final String PAUSE="fetch.session-pause-resume", MOVE="fetch.session-partition-move";
    static final List<String> IDS=List.of(PAUSE,MOVE);
    private static final Fragment.Parameter TOPIC=Fragment.Parameter.string("topic","[A-Za-z][A-Za-z0-9_-]{0,63}",Optional.of("orders"));
    static Catalogue.Entry instantiate(String id,Map<String,String> args){
        boolean pause=PAUSE.equals(id);if(!pause && !MOVE.equals(id))throw new IllegalArgumentException("unknown Fetch continuity recipe");
        String topic=Fragment.binding(List.of(TOPIC),args).apply("${topic}");var p=new TopicPartition(topic,0);var q=new TopicPartition(topic,1);
        var steps=new ArrayList<Step>();var actions=new ArrayList<Action>();var assertions=new ArrayList<Assertion>();var answers=new ActionAnswers();
        for(var partition:List.of(p,q))steps.add(new Step.Mutate(new ClusterMutation.MoveLeader(partition,new BrokerId(0))));
        steps.add(new Step.StartWorkload());actions.add(new Open("writer"));
        actions.add(write(0,pause?"a0":"p0-before"));actions.add(write(1,pause?"b0":"p1-before"));
        actions.add(new Open("reader"));actions.add(new PollRecords("reader",2,45000));answers.delivered(ActionRef.generated(actions.size()),List.of(ActionAnswers.at(0,0,pause?"a0":"p0-before"),ActionAnswers.at(1,0,pause?"b0":"p1-before")));
        actions.add(new Checkpoint("established"));steps.add(new Step.AwaitWorkloadCheckpoint("established",Step.CheckpointMode.LIVE_CONTROL_LANE));
        steps.add(new Step.AwaitIncrementalFetch(0,Duration.ofSeconds(45)));steps.add(topology("before",topic));
        if(pause){
            steps.add(new Step.ResumeWorkload("established"));actions.add(new SetFetchPaused("reader",List.of(1),true));
            actions.add(new Checkpoint("paused"));steps.add(new Step.AwaitWorkloadCheckpoint("paused",Step.CheckpointMode.LIVE_CONTROL_LANE));
            steps.add(new Step.AwaitIncrementalFetch(0,Duration.ofSeconds(30),1,1,Optional.of("before")));steps.add(topology("forgotten",topic));steps.add(new Step.ResumeWorkload("paused"));
            actions.add(write(1,"b1"));actions.add(write(0,"a1"));actions.add(new PollRecords("reader",1,30000));answers.delivered(ActionRef.generated(actions.size()),List.of(ActionAnswers.at(0,1,"a1")));
            actions.add(new SetFetchPaused("reader",List.of(1),false));actions.add(new PollRecords("reader",1,30000));answers.delivered(ActionRef.generated(actions.size()),List.of(ActionAnswers.at(1,1,"b1")));
            assertions.add(new FetchForgottenOracle(q,0,"before","forgotten",1));
        }else{
            var rule=new RuleId("stale-fetch");// An incremental Fetch names no partitions, so the rule scopes the established session by broker and may take the parked long poll; the oracle checks the correlated rule error and independently establishes partition 0 membership in the session.
            var selector=new RequestSelector(KafkaApiKey.of(1),Optional.empty(),Optional.empty(),Optional.empty(),new Occurrence(1,OccurrenceScope.CLUSTER)).onBroker(0).includingPending();
            steps.add(new Step.Inject(new FaultRule(rule,selector,RequestPhase.BEFORE_APPLY,new RuleAction.ReturnError(KafkaErrorCode.of(6)))));
            steps.add(new Step.Mutate(new ClusterMutation.MoveLeader(p,new BrokerId(1)),Step.MutationTiming.DURING_WORKLOAD));steps.add(topology("moved",topic));steps.add(new Step.ResumeWorkload("established"));
            actions.add(write(0,"p0-after"));actions.add(write(1,"p1-after"));actions.add(new Checkpoint("produced"));steps.add(new Step.AwaitWorkloadCheckpoint("produced",Step.CheckpointMode.LIVE_CONTROL_LANE));steps.add(new Step.AwaitFaultApplied(rule,Duration.ofSeconds(30)));steps.add(new Step.ResumeWorkload("produced"));
            actions.add(new PollNative("reader",PollMode.CONTAINS_VALUE,"p0-after",true,60000));answers.pollContains(ActionRef.generated(actions.size()),"p0-after");
            assertions.add(new FetchSessionMoveOracle(p,0,1,"before","moved","recovered",rule));
        }
        actions.add(new Close("reader"));actions.add(new Close("writer"));steps.add(new Step.AwaitWorkload());
        if(!pause)steps.add(new Step.Witness("recovered",new StateRequest(new StateQuery.Topology(Set.of(topic),Set.of()),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.AFTER_WORKLOAD));
        for(int i=0;i<2;i++){var partition=i==0?p:q;String name="log-"+i;steps.add(new Step.Witness(name,new StateRequest(new StateQuery.LogRead(partition,16,ReadIsolation.READ_UNCOMMITTED),ConsistencyGuarantee.UNORDERED),Step.WitnessTiming.AFTER_WORKLOAD));assertions.add(new LogValuesOracle(name,partition,pause?(i==0?List.of("a0","a1"):List.of("b0","b1")):(i==0?List.of("p0-before","p0-after"):List.of("p1-before","p1-after")),Set.of()));}
        String description=pause?"An established native subscription pauses one partition, independently observes a forgotten-partition request on the same incremental session, receives only the live partition while paused, then receives the paused record after resume.":"An established two-partition native subscription survives a scoped stale Fetch refusal and one partition's leader movement, receiving the moved partition's new record on the same client.";
        answers.oracle().ifPresent(assertions::add);
        var scenario=new Scenario(id,new ClusterSpecification(2,List.of(new TopicSpec(topic,2)),KafkaTarget.of(3,7)),Set.of(),steps,assertions,Duration.ofMinutes(5));
        return new Catalogue.Entry(id,"1",description,scenario,List.of(TOPIC),Map.of("topic",topic),topic,"",List.of(description),Optional.of(PlanBuilder.generated(topic,List.of(Actor.producer("writer",1),Actor.subscribedConsumer("reader")),actions)));
    }
    private static Produce write(int p,String value){return new Produce("writer",List.of(new ActorWorkload.Record(new Fixed(p),value)));}
    private static Step.Witness topology(String name,String topic){return new Step.Witness(name,new StateRequest(new StateQuery.Topology(Set.of(topic),Set.of()),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED);}
}
