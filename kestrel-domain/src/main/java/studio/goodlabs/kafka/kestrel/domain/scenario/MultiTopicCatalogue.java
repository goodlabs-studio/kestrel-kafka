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
import studio.goodlabs.kafka.kestrel.domain.kafka.*;
import studio.goodlabs.kafka.kestrel.domain.state.*;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;
final class MultiTopicCatalogue {
    static final String DELETE="metadata.deleted-subscription-topic";
    private static final Fragment.Parameter TOPIC=Fragment.Parameter.string("topic","[A-Za-z][A-Za-z0-9_-]{0,59}",Optional.of("orders"));
    static Catalogue.Entry instantiate(String id,Map<String,String> args){
        String doomed=Fragment.binding(List.of(TOPIC),args).apply("${topic}"), kept=doomed+"-keep";
        var p=new TopicPartition(doomed,0);var q=new TopicPartition(kept,0);
        var plan=new PlanBuilder();
        plan.operation(new Open("writer"));var d0=plan.operation(write(doomed,"d0"));var k0=plan.operation(write(kept,"k0"));
        plan.operation(new OpenSubscription("reader",List.of(doomed,kept),200,2000,500));
        var first=plan.operation(new PollTopicRecords("reader",2,true,45000));
        plan.operation(new Checkpoint("before-delete"));var k1=plan.operation(write(kept,"k1"));
        var second=plan.operation(new PollTopicRecords("reader",1,true,60000));
        plan.operation(new Close("reader"));plan.operation(new Close("writer"));plan.operation(new Open("probe"));
        var refused=plan.operation(new WireMetadata("probe",doomed,12,20000));plan.operation(new Close("probe"));
        var steps=List.<Step>of(new Step.StartWorkload(),new Step.AwaitWorkloadCheckpoint("before-delete",Step.CheckpointMode.LIVE_CONTROL_LANE),topology("before",doomed,kept,Step.WitnessTiming.WHEN_REACHED),new Step.Mutate(new ClusterMutation.DeleteTopic(doomed),Step.MutationTiming.DURING_WORKLOAD),topology("deleted",doomed,kept,Step.WitnessTiming.WHEN_REACHED),new Step.ResumeWorkload("before-delete"),new Step.AwaitWorkload(),topology("final",doomed,kept,Step.WitnessTiming.AFTER_WORKLOAD),new Step.Witness("surviving-log",StateRequest.unordered(new StateQuery.LogRead(q,8,ReadIsolation.READ_UNCOMMITTED)),Step.WitnessTiming.AFTER_WORKLOAD));
        var assertions=List.<Assertion>of(new StateInvariantOracle("only the named topic disappears",List.of(new StateInvariant.TopicLayout("before",doomed,OptionalInt.of(1)),new StateInvariant.TopicLayout("deleted",doomed,OptionalInt.empty()),new StateInvariant.TopicLayout("final",doomed,OptionalInt.empty()),new StateInvariant.TopicIdentityUnchanged("before","final",kept))),new LogValuesOracle("surviving-log",q,List.of("k0","k1"),Set.of()),
                // the three native Produce attempts are acknowledged, and exact Metadata refuses the deleted name; the two subscription polls return exactly the initial
                // records of both topics, then the one record of the surviving topic. The golden baseline states them in this order, which is not the plan's, so the
                // statement stays keyed by the operations' references rather than attached to them.
                new ActionAnswerOracle(List.of(new ActionAnswerOracle.ProduceAttempt(d0.ref(),ActionAnswerOracle.AttemptOutcome.SUCCESS,Set.of()),new ActionAnswerOracle.ProduceAttempt(k0.ref(),ActionAnswerOracle.AttemptOutcome.SUCCESS,Set.of()),
                        new ActionAnswerOracle.ProduceAttempt(k1.ref(),ActionAnswerOracle.AttemptOutcome.SUCCESS,Set.of()),new ActionAnswerOracle.Metadata(refused.ref(),3,List.of(),List.of()),
                        new ActionAnswerOracle.TopicDelivery(first.ref(),List.of(ActionAnswers.topicAt(doomed,0,0,"d0"),ActionAnswers.topicAt(kept,0,0,"k0")),true),new ActionAnswerOracle.TopicDelivery(second.ref(),List.of(ActionAnswers.topicAt(kept,0,1,"k1")),true))));
        String description="A native two-topic subscription consumes both initial records, one topic is independently deleted while the same consumer remains live, the original producer and reader make progress on the surviving topic without any extra delivery, and exact Metadata refuses the deleted name.";
        var scenario=new Scenario(id,new ClusterSpecification(2,List.of(new TopicSpec(doomed,1),new TopicSpec(kept,1)),KafkaTarget.of(3,7)),Set.of(),steps,assertions,Duration.ofMinutes(5));
        return new Catalogue.Entry(id,"1",description,scenario,List.of(TOPIC),Map.of("topic",doomed),doomed,"",List.of(description),Optional.of(plan.build(doomed,List.of(Actor.producer("writer",1),Actor.subscribedConsumer("reader"),Actor.wire("probe")))));
    }
    private static ProduceAttempt write(String topic,String value){return new ProduceAttempt("writer",new ActorWorkload.Record(new Fixed(0),value),30000,0,topic);}
    private static Step.Witness topology(String name,String a,String b,Step.WitnessTiming timing){return new Step.Witness(name,new StateRequest(new StateQuery.Topology(Set.of(a,b),Set.of()),ConsistencyGuarantee.AT_LEAST_FRONTIER),timing);}
}
