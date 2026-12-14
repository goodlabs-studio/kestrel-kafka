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

/** A future topic is an address bound, not a provisioned resource. */
final class TopicLifecycleCatalogue {
    static final String CONCURRENT="metadata.concurrent-auto-create", LATE="metadata.create-after-discovery", TRANSIENT="metadata.auto-create-transient", MISSING="metadata.missing-topic-bounded";
    static final List<String> IDS=List.of(CONCURRENT,LATE,TRANSIENT,MISSING);
    private static final Fragment.Parameter TOPIC=Fragment.Parameter.string("topic","[A-Za-z][A-Za-z0-9_-]{0,63}",Optional.of("orders"));
    private final String topic;
    private final TopicPartition p;
    private final List<Actor> actors=new ArrayList<>();
    private final List<Action> actions=new ArrayList<>();
    private final List<Step> steps=new ArrayList<>();
    private final List<Assertion> assertions=new ArrayList<>();
    private final ActionAnswers answers=new ActionAnswers();
    private final List<StateInvariant> states=new ArrayList<>();
    private TopicLifecycleCatalogue(String topic){this.topic=topic;p=new TopicPartition(topic,0);}
    static Catalogue.Entry instantiate(String id,Map<String,String> args){return new TopicLifecycleCatalogue(Fragment.binding(List.of(TOPIC),args).apply("${topic}")).build(id);}
    private Catalogue.Entry build(String id){
        String raw=topic+"-raw",anchor=topic+"-anchor";
        var cluster=new ClusterSpecification(2,List.of(new TopicSpec(anchor,1)),KafkaTarget.of(3,7)).withAutoCreation((id.equals(LATE)||id.equals(MISSING))?TopicAutoCreation.DISABLED:TopicAutoCreation.enabled(1));
        steps.add(layout("absent",topic,raw));states.add(absent("absent",topic));states.add(absent("absent",raw));
        steps.add(new Step.StartWorkload());String description;
        if(id.equals(CONCURRENT)){
            var values=List.of("c0","c1","c2","c3");
            for(int i=0;i<4;i++){String actor="writer"+i;actors.add(Actor.producer(actor,1));actions.add(new OpenDiscovery(actor,true,OptionalInt.empty(),0,0,0));}
            for(int i=0;i<4;i++)actions.add(new QueueProduce("writer"+i,List.of(record(values.get(i)))));
            for(int i=0;i<4;i++){actions.add(new AwaitAcks("writer"+i,90000));answers.allAcknowledged(ActionRef.generated(actions.size()));}
            for(int i=0;i<4;i++)actions.add(new Close("writer"+i));
            mark("created",false,layout("created",topic),offsets("stored",p),log("stored-log"));
            states.add(new StateInvariant.TopicLayout("created",topic,OptionalInt.of(1)));states.add(new StateInvariant.EndOffset("stored",p,Comparison.EXACTLY,4));
            assertions.add(new LogValuesOracle("stored-log",p,values,Set.of(),true));
            actors.add(Actor.directConsumer("reader"));actions.add(new OpenDirectConsumer("reader",List.of(new DirectPartition(0,0)),ResetPolicy.EARLIEST,0));
            actions.add(new PollRecords("reader",4,60000));answers.deliveredUnordered(ActionRef.generated(actions.size()),ActionAnswers.run(0,0,4,values::get));actions.add(new Close("reader"));
            mark("read",false,layout("after-read",topic));states.add(new StateInvariant.TopicIdentityUnchanged("created","after-read",topic));
            description="Four separate native producers queue writes to a missing auto-created topic before any acknowledgement wait. Every record is acknowledged, stored once and read back; independent topology proves one stable topic incarnation.";
        }else if(id.equals(LATE)){
            actors.add(Actor.producer("writer",1));actors.add(Actor.subscribedConsumer("reader"));
            actions.add(new OpenDiscovery("writer",false,OptionalInt.of(-1),90000,200,2000));actions.add(new OpenDiscovery("reader",false,OptionalInt.empty(),0,200,2000));
            actions.add(new QueueProduce("writer",List.of(record("early"))));
            actions.add(new PollNative("reader",PollMode.ONE_CALL,"",true,1000));answers.pollEmpty(ActionRef.generated(actions.size()));
            actions.add(new AwaitDiscovery("reader",false,30000));actions.add(new AwaitDiscovery("writer",true,30000));
            mark("missing",true,layout("still-absent",topic),new Step.Mutate(new ClusterMutation.CreateTopic(new TopicSpec(topic,1)),Step.MutationTiming.DURING_WORKLOAD));states.add(absent("still-absent",topic));
            actions.add(new AwaitAcks("writer",90000));answers.allAcknowledged(ActionRef.generated(actions.size()));actions.add(new PollRecords("reader",1,60000));answers.delivered(ActionRef.generated(actions.size()),List.of(ActionAnswers.at(0,0,"early")));actions.add(new Close("reader"));actions.add(new Close("writer"));
            mark("done",false,layout("created",topic),offsets("stored",p),log("stored-log"));states.add(new StateInvariant.TopicLayout("created",topic,OptionalInt.of(1)));states.add(new StateInvariant.EndOffset("stored",p,Comparison.EXACTLY,1));assertions.add(new LogValuesOracle("stored-log",p,List.of("early"),Set.of()));
            description="A producer and subscribed consumer each read Metadata while the primary topic is independently absent, the first consumer poll is empty and Produce has no callback. Explicit creation occurs with the producer outstanding; the same clients recover and independently witnessed storage contains one record.";
        }else if(id.equals(MISSING)){
            mark("resource-baseline",false,offsets("raw-start",new TopicPartition(anchor,0)));
            actors.add(Actor.wire("wire"));actions.add(new Open("wire"));actions.add(new WireMetadata("wire",topic,12,10000));answers.metadata(ActionRef.generated(actions.size()),3,List.of(),List.of());
            mark("raw-refusal",false,layout("after-raw",topic),offsets("native-start",new TopicPartition(anchor,0)));states.add(absent("after-raw",topic));
            assertions.add(new CountOracle(KafkaApiKey.of(3),CountOracle.Target.REQUESTS,Comparison.EXACTLY,1,"raw-start","native-start",topic));
            actors.add(Actor.producer("writer",1));actions.add(new OpenDiscovery("writer",false,OptionalInt.of(3),40000,200,0));
            actions.add(new ProduceAttempt("writer",record("x"),45000,0,topic));answers.outcome(ActionRef.generated(actions.size()),ActionAnswerOracle.AttemptOutcome.ERROR_CODES,Set.of(3));
            mark("native-refusal",false,offsets("native-end",new TopicPartition(anchor,0)));states.add(absent("quiet-absent",topic));
            for(var bound:List.of(Comparison.AT_LEAST,Comparison.AT_MOST))assertions.add(new CountOracle(KafkaApiKey.of(3),CountOracle.Target.REQUESTS,bound,bound==Comparison.AT_LEAST?2:12,"native-start","native-end",topic));
            actions.add(new Close("writer"));actions.add(new Close("wire"));
            // External slot is completed before ResumeWorkload, therefore capture the start frontier at a second checkpoint.
            mark("resource-released",false);mark("quiet-start",false,offsets("quiet-start",new TopicPartition(anchor,0)));
            actions.add(new WaitInterval(3000));mark("quiet-end",false,offsets("quiet-end",new TopicPartition(anchor,0)),layout("quiet-absent",topic));
            assertions.add(new CountOracle(KafkaApiKey.of(3),CountOracle.Target.REQUESTS,Comparison.EXACTLY,0,"quiet-start","quiet-end",topic));
            // No application actor remains. All data and resource-mutating traffic is forbidden in this isolated run;
            // unrelated cluster discovery (ApiVersions, all-topics Metadata or DescribeCluster) is not treated as missing-topic traffic.
            assertions.add(new RequestApiAllowlistOracle("quiet-start","quiet-end",List.of(KafkaApiKey.of(3),KafkaApiKey.of(18),KafkaApiKey.of(60))));
            description="Exact named Metadata v12 refuses a missing topic without creation. A native producer with three unknown-topic retries gets the same Kafka error within 45 seconds and 2–12 named requests. After both clients close and any external resource-release overlay completes, a full three-second interval has no named discovery or application data/resource requests; independent topology still shows absence.";
        }else if(id.equals(TRANSIENT)){
            actors.add(Actor.wire("wire"));actions.add(new Open("wire"));
            mark("raw-armed",false,offsets("raw-start",new TopicPartition(anchor,0)),patch(raw,"raw-first",1,5),patch(raw,"raw-second",2,3));
            metadata(raw,5);metadata(raw,3);metadata(raw,0);int first=actions.size();
            steps.add(new Step.AwaitFaultApplied(new RuleId("raw-first"),Duration.ofSeconds(10)));steps.add(new Step.AwaitFaultApplied(new RuleId("raw-second"),Duration.ofSeconds(10)));
            mark("raw-created",false,layout("raw-created",raw));assertions.add(new MetadataTopologyOracle("wire",ActionRef.generated(first),raw,"raw-created"));
            metadata(raw,0);int again=actions.size();actions.add(new Close("wire"));
            mark("raw-again",false,layout("raw-again",raw),offsets("raw-end",new TopicPartition(anchor,0)));
            states.add(new StateInvariant.TopicLayout("raw-created",raw,OptionalInt.of(1)));states.add(new StateInvariant.TopicIdentityUnchanged("raw-created","raw-again",raw));assertions.add(new MetadataTopologyOracle("wire",ActionRef.generated(again),raw,"raw-again"));
            assertions.add(new CountOracle(KafkaApiKey.of(3),CountOracle.Target.REQUESTS,Comparison.EXACTLY,4,"raw-start","raw-end",raw));
            actors.add(Actor.producer("writer",1));actions.add(new OpenDiscovery("writer",true,OptionalInt.of(-1),60000,200,0));
            mark("native-armed",false,layout("native-absent",topic),offsets("native-start",new TopicPartition(anchor,0)),patch(topic,"native-first",1,5),patch(topic,"native-second",2,3));states.add(absent("native-absent",topic));
            actions.add(new Produce("writer",List.of(record("through-the-window")),60000));
            steps.add(new Step.AwaitFaultApplied(new RuleId("native-first"),Duration.ofSeconds(10)));steps.add(new Step.AwaitFaultApplied(new RuleId("native-second"),Duration.ofSeconds(10)));
            mark("native-stored",false,layout("native-created",topic),offsets("stored",p),log("stored-log"),offsets("native-end",new TopicPartition(anchor,0)));
            actions.add(new Close("writer"));
            states.add(new StateInvariant.TopicLayout("native-created",topic,OptionalInt.of(1)));states.add(new StateInvariant.EndOffset("stored",p,Comparison.EXACTLY,1));assertions.add(new LogValuesOracle("stored-log",p,List.of("through-the-window"),Set.of()));assertions.add(new CountOracle(KafkaApiKey.of(3),CountOracle.Target.REQUESTS,Comparison.AT_MOST,12,"native-start","native-end",topic));
            for(String rule:List.of("raw-first","raw-second","native-first","native-second"))assertions.add(new FaultAppliedAssertion(new RuleId(rule),1));
            description="Named exact Metadata v12 with auto-creation relays LEADER_NOT_AVAILABLE then UNKNOWN_TOPIC_OR_PARTITION, then the actual stable topic ID. Four raw requests are not replayed; a separate native producer rides through both actual patches within a bounded Metadata budget and stores one record.";
        }else throw new IllegalArgumentException("unknown lifecycle scenario");
        steps.add(new Step.AwaitWorkload());assertions.add(new StateInvariantOracle("independent topic lifecycle",states));
        answers.oracle().ifPresent(assertions::add);
        var scenario=new Scenario(id,cluster,Set.of(),steps,assertions,Duration.ofMinutes(5));
        return new Catalogue.Entry(id,"1",description,scenario,List.of(TOPIC),Map.of("topic",topic),topic,"",List.of(description),Optional.of(PlanBuilder.generated(topic,actors,actions,id.equals(MISSING)?List.of("resource-baseline","resource-released"):List.of(),1)));
    }
    private ActorWorkload.Record record(String value){return new ActorWorkload.Record(new Fixed(0),value);}
    private void metadata(String name,int error){actions.add(new WireMetadata("wire",name,12,10000,true));answers.metadata(ActionRef.generated(actions.size()),error,error==0?List.of(new ActionAnswerOracle.MetadataPartition(0,0,OptionalInt.empty(),List.of(),List.of())):List.of(),List.of());}
    private Step.Inject patch(String topic,String rule,int occurrence,int code){return new Step.Inject(new FaultRule(new RuleId(rule),new RequestSelector(KafkaApiKey.of(3),Optional.of(topic),Optional.empty(),new Occurrence(occurrence,OccurrenceScope.CLUSTER)),RequestPhase.BEFORE_SEND,new RuleAction.PatchResponse(List.of(new ResponsePatch.SetTopicError(topic,KafkaErrorCode.of(code))))));}
    private static StateInvariant absent(String witness,String topic){return new StateInvariant.TopicLayout(witness,topic,OptionalInt.empty());}
    private static Step.Witness layout(String name,String... topics){return new Step.Witness(name,new StateRequest(StateQuery.Topology.ofTopics(topics),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED);}
    private static Step.Witness offsets(String name,TopicPartition p){return new Step.Witness(name,new StateRequest(new StateQuery.PartitionOffsets(Set.of(p)),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED);}
    private Step.Witness log(String name){return new Step.Witness(name,new StateRequest(new StateQuery.LogRead(p,32,ReadIsolation.READ_UNCOMMITTED),ConsistencyGuarantee.UNORDERED),Step.WitnessTiming.WHEN_REACHED);}
    private void mark(String name,boolean live,Step... inside){actions.add(new Checkpoint(name));steps.add(new Step.AwaitWorkloadCheckpoint(name,live?Step.CheckpointMode.LIVE_CONTROL_LANE:Step.CheckpointMode.QUIESCENT));steps.addAll(List.of(inside));steps.add(new Step.ResumeWorkload(name));}
}
