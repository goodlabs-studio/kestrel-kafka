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

/** Native producer identity and explicit application delivery outcomes across topology changes. */
final class NativeProducerCatalogue {
    static final String DELIVERY="produce.delivery-timeout-outage", TWO_TOPICS="produce.two-topic-leader-move", UNKNOWN="produce.spurious-unknown-topic", AUTH="produce.topic-authorization-isolation";
    static final List<String> IDS=List.of(DELIVERY,TWO_TOPICS,UNKNOWN,AUTH);
    private static final Fragment.Parameter TOPIC=Fragment.Parameter.string("topic","[A-Za-z][A-Za-z0-9_-]{0,63}",Optional.of("orders"));
    private final String topic,other;
    private final TopicPartition primary,secondary;
    private final List<Action> actions=new ArrayList<>();
    private final List<Step> steps=new ArrayList<>();
    private final List<Assertion> assertions=new ArrayList<>();
    private final ActionAnswers answers=new ActionAnswers();
    private final ReadExpectations reads=new ReadExpectations();
    private NativeProducerCatalogue(String topic) { this.topic=topic; other=topic+"-other"; primary=new TopicPartition(topic,0); secondary=new TopicPartition(other,0); }
    static Catalogue.Entry instantiate(String id,Map<String,String> args) {return new NativeProducerCatalogue(Fragment.binding(List.of(TOPIC),args).apply("${topic}")).build(id);}
    private Catalogue.Entry build(String id) {
        var topics=new ArrayList<>(List.of(new TopicSpec(topic,1)));
        if(!id.equals(DELIVERY)) topics.add(new TopicSpec(other,1));
        var writer=id.equals(DELIVERY)?Actor.profiledProducer("writer",new ProducerProfile(4000,2000,2000,1000)):id.equals(TWO_TOPICS)?Actor.idempotentProducer("writer"):Actor.producer("writer",1);
        steps.add(new Step.Mutate(new ClusterMutation.MoveLeader(primary,new BrokerId(0))));
        if(id.equals(TWO_TOPICS)) steps.add(new Step.Mutate(new ClusterMutation.MoveLeader(secondary,new BrokerId(0))));
        steps.add(new Step.StartWorkload()); actions.add(new Open("writer")); actions.add(new Metadata("writer"));
        String description;
        if(id.equals(DELIVERY)) {
            write(topic,"before",10000,0);
            boundary("down",new Step.Mutate(new ClusterMutation.SetBrokerAvailability(new BrokerId(0),BrokerAvailability.UNAVAILABLE)));
            actions.add(new ProduceAttempt("writer",record("lost"),30000,0));answers.outcome(ActionRef.generated(actions.size()),ActionAnswerOracle.AttemptOutcome.CLIENT_FAILURE,Set.of());
            boundary("restore",new Step.Mutate(new ClusterMutation.SetBrokerAvailability(new BrokerId(0),BrokerAvailability.AVAILABLE)));
            write(topic,"after",10000,60000);
            read(topic,"primary-log",List.of("before","after"));
            description="One non-idempotent native producer uses a 4-second delivery timeout and 2-second request/overhead settings. Its outage record must fail via the native client before the 30-second observation deadline. After restoration the same producer recovers; failed record must never appear in the complete log.";
        } else if(id.equals(TWO_TOPICS)) {
            write(topic,"a-before",30000,0); write(other,"b-before",30000,0);
            boundary("move",offsets("before-move"),new Step.Mutate(new ClusterMutation.MoveLeader(primary,new BrokerId(1))),new Step.Mutate(new ClusterMutation.MoveLeader(secondary,new BrokerId(1))));
            for(int i=0;i<3;i++) {write(topic,"a-after-"+i,60000,0);write(other,"b-after-"+i,60000,0);}
            read(topic,"primary-log",List.of("a-before","a-after-0","a-after-1","a-after-2"));
            read(other,"secondary-log",List.of("b-before","b-after-0","b-after-1","b-after-2"));
            description="One long-lived idempotent producer writes two topics, both of whose leaders move from broker zero to broker one. Each topic independently retains exactly its own ordered records through the native client and in the backend.";
        } else if(id.equals(UNKNOWN)) {
            write(topic,"before",30000,0); write(other,"sibling-before",30000,0);
            var rule=new RuleId("spurious-unknown");
            boundary("fault",topology("identity-before"),offsets("before-fault"),new Step.Inject(new FaultRule(rule,RequestSelector.of(KafkaApiKey.of(0),topic,0,new Occurrence(1,OccurrenceScope.CLUSTER)),RequestPhase.BEFORE_APPLY,new RuleAction.ReturnError(KafkaErrorCode.of(3)))));
            write(topic,"after",15000,60000);
            boundary("recovered",topology("identity-after"),offsets("after-fault"));
            steps.add(new Step.AwaitFaultApplied(rule,Duration.ofSeconds(5)));
            assertions.add(new FaultAppliedAssertion(rule,1));
            assertions.add(new StateInvariantOracle("topic incarnation retained",List.of(new StateInvariant.TopicIdentityUnchanged("identity-before","identity-after",topic))));
            // Count before the readback client starts, matching the original recovery-only window.
            assertions.add(new CountOracle(KafkaApiKey.of(3),CountOracle.Target.REQUESTS,Comparison.AT_MOST,12,"before-fault","after-fault"));
            read(topic,"primary-log",List.of("before","after"));
            description="One native non-idempotent producer recovers a spurious UNKNOWN_TOPIC_OR_PARTITION with a bounded Metadata refresh; the independent topic identity stays the same and the recovered record appears once. A sibling topic is seeded, not a claim of sibling isolation.";
        } else if(id.equals(AUTH)) {
            write(topic,"before",20000,0); write(other,"ok-before",20000,0);
            var rule=new RuleId("topic-authorization-denied");
            boundary("deny",offsets("before-denial"),new Step.Inject(new FaultRule(rule,RequestSelector.of(KafkaApiKey.of(0),topic,0,new Occurrence(1,OccurrenceScope.CLUSTER)),RequestPhase.BEFORE_APPLY,new RuleAction.ReturnError(KafkaErrorCode.of(29)))));
            actions.add(new ProduceAttempt("writer",record("denied"),20000,0,topic));answers.outcome(ActionRef.generated(actions.size()),ActionAnswerOracle.AttemptOutcome.ERROR_CODES,Set.of(29));
            steps.add(new Step.AwaitFaultApplied(rule,Duration.ofSeconds(5)));
            write(other,"ok-during",20000,0);
            boundary("restoring",offsets("after-denial"));
            write(topic,"restored",20000,0);
            read(topic,"primary-log",List.of("before","restored"));
            read(other,"secondary-log",List.of("ok-before","ok-during"));
            assertions.add(new FaultAppliedAssertion(rule,1));
            assertions.add(new PartitionTrafficOracle(KafkaApiKey.of(0),primary,"before-denial","after-denial",1,2,OptionalInt.empty(),true,Set.of(29)));
            description="One native non-idempotent producer receives terminal TOPIC_AUTHORIZATION_FAILED for one topic, while a sibling topic remains writable. At most two Produce requests target the denied partition in the denial window; both complete backend logs and native reads exclude the failed record and show sibling progress and restored access.";
        } else throw new IllegalArgumentException("unknown native producer recipe");
        actions.add(new Close("writer")); steps.add(new Step.AwaitWorkload());
        log("primary-log",primary);
        if(id.equals(TWO_TOPICS)) {log("secondary-log",secondary); contents("primary-log",primary,"a-before","a-after-0","a-after-1","a-after-2"); contents("secondary-log",secondary,"b-before","b-after-0","b-after-1","b-after-2");}
        else if(id.equals(AUTH)) {log("secondary-log",secondary); contents("primary-log",primary,"before","restored"); contents("secondary-log",secondary,"ok-before","ok-during");}
        else contents("primary-log",primary,"before","after");
        reads.oracle(topic).ifPresent(assertions::add);
        answers.oracle().ifPresent(assertions::add);
        var scenario=new Scenario(id,new ClusterSpecification(2,topics,KafkaTarget.of(3,7)),Set.of(),steps,assertions,Duration.ofMinutes(8));
        return new Catalogue.Entry(id,"1",description,scenario,List.of(TOPIC),Map.of("topic",topic),topic,"",List.of(description),Optional.of(PlanBuilder.generated(topic,List.of(writer),actions)));
    }
    private static ActorWorkload.Record record(String value) {return new ActorWorkload.Record(new Fixed(0),value);}
    private void write(String target,String value,int timeout,int retry) {actions.add(new ProduceAttempt("writer",record(value),timeout,retry,target));answers.outcome(ActionRef.generated(actions.size()),ActionAnswerOracle.AttemptOutcome.SUCCESS,Set.of());}
    private void read(String target,String witness,List<String> values) {actions.add(new ReadValuesWindow(0,ReadIsolation.READ_UNCOMMITTED,30000,witness,target));reads.agreesWithLog(ActionRef.generated(actions.size()),ReadIsolation.READ_UNCOMMITTED,target,0,witness);}
    private void boundary(String name,Step... work) {actions.add(new Checkpoint(name));steps.add(new Step.AwaitWorkloadCheckpoint(name));steps.addAll(List.of(work));steps.add(new Step.ResumeWorkload(name));}
    private Step.Witness topology(String name) {return new Step.Witness(name,new StateRequest(new StateQuery.Topology(Set.of(topic),Set.of()),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED);}
    private Step.Witness offsets(String name) {return new Step.Witness(name,new StateRequest(new StateQuery.PartitionOffsets(Set.of(primary)),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED);}
    private void log(String name,TopicPartition partition) {steps.add(new Step.Witness(name,new StateRequest(new StateQuery.LogRead(partition,32,ReadIsolation.READ_UNCOMMITTED),ConsistencyGuarantee.UNORDERED),Step.WitnessTiming.WHEN_REACHED));}
    private void contents(String name,TopicPartition partition,String... values) {assertions.add(new LogValuesOracle(name,partition,List.of(values),Set.of()));}
}
