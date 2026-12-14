// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package studio.goodlabs.kafka.kestrel.domain.scenario;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActionAnswerOracle;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import studio.goodlabs.kafka.kestrel.domain.identity.WitnessRef;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.assertion.*;
import studio.goodlabs.kafka.kestrel.domain.cluster.*;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.fault.*;
import studio.goodlabs.kafka.kestrel.domain.kafka.*;
import studio.goodlabs.kafka.kestrel.domain.state.*;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;

/** Direct assignment is deliberately not consumer-group membership. The same client polls across faults. */
final class DirectConsumerCatalogue {
    static final String FENCED="fetch.live-fenced-epoch", UNKNOWN="fetch.live-unknown-topic-id",
            INCONSISTENT="fetch.live-inconsistent-topic-id", RETENTION="fetch.retention-reset-policy", GAP="fetch.retention-mid-read";
    static final List<String> IDS=List.of(FENCED,UNKNOWN,INCONSISTENT,RETENTION,GAP);
    private static final Fragment.Parameter TOPIC=Fragment.Parameter.string("topic","[A-Za-z][A-Za-z0-9_-]{0,63}",Optional.of("orders"));
    private final String topic;
    private final TopicPartition p;
    private final List<Action> actions=new ArrayList<>();
    private final List<Actor> actors=new ArrayList<>();
    private final List<Step> steps=new ArrayList<>();
    private final List<Assertion> assertions=new ArrayList<>();
    private final WireExpectations wire=new WireExpectations();
    private final ActionAnswers answers=new ActionAnswers();
    private DirectConsumerCatalogue(String topic) { this.topic=topic; p=new TopicPartition(topic,0); }
    static Catalogue.Entry instantiate(String id,Map<String,String> args) {
        return new DirectConsumerCatalogue(Fragment.binding(List.of(TOPIC),args).apply("${topic}")).build(id);
    }
    private Catalogue.Entry build(String id) {
        boolean retention=id.equals(RETENTION), gap=id.equals(GAP);
        int end=retention?10:gap?20:2, start=retention?6:gap?15:0;
        actors.add(Actor.producer("writer",1)); actors.add(Actor.directConsumer("reader"));
        steps.add(new Step.Mutate(new ClusterMutation.MoveLeader(p,new BrokerId(0))));
        steps.add(new Step.StartWorkload()); actions.add(new Open("writer")); actions.add(new Metadata("writer"));
        int initial=retention||gap?end:1;
        for(int i=0;i<initial;i++) write(i);
        String description;
        if(retention) {
            boundary("seeded",false,new Step.Mutate(new ClusterMutation.AdvanceLogStart(p,6)));
            open("reader",ResetPolicy.EARLIEST,0); poll("reader",6,10,45000); actions.add(new Close("reader"));
            actors.add(Actor.directConsumer("strict")); open("strict",ResetPolicy.NONE,0);
            actions.add(new PollRecords("strict",0,true,true,30000)); answers.pollError(ActionRef.generated(actions.size()),1); actions.add(new Close("strict"));
            offsets(6,10);
            description="Retention beyond a directly assigned consumer's position: earliest reset reads the surviving records, no-reset surfaces OFFSET_OUT_OF_RANGE, exact ListOffsets proves both boundaries.";
        } else if(gap) {
            var hold=new RuleId("sixth-fetch");
            // Only one reader exists. Fetch sessions can omit the partition, so count cluster Fetches as in the original.
            boundary("seeded",false,new Step.Inject(new FaultRule(hold,new RequestSelector(KafkaApiKey.of(1),Optional.empty(),Optional.empty(),new Occurrence(6,OccurrenceScope.CLUSTER)),RequestPhase.BEFORE_APPLY,new RuleAction.HoldRequest())));
            open("reader",ResetPolicy.EARLIEST,1); poll("reader",0,5,45000);
            boundary("first-five",true,new Step.AwaitHold(hold),new Step.Mutate(new ClusterMutation.AdvanceLogStart(p,15),Step.MutationTiming.DURING_WORKLOAD),new Step.ReleaseHold(hold));
            poll("reader",15,20,45000); actions.add(new Close("reader")); offsets(15,20);
            assertions.add(new FaultAppliedAssertion(hold,1));
            description="Hold the sixth Fetch before apply; retention advances past the same consumer's position. It reads exactly offsets 0–4 and 15–19, then exact ListOffsets confirms the gap.";
        } else {
            int error=switch(id) { case FENCED->74; case UNKNOWN->100; case INCONSISTENT->103; default->throw new IllegalArgumentException("unknown direct-consumer recipe"); };
            open("reader",ResetPolicy.EARLIEST,0); poll("reader",0,1,30000);
            // Two single-occurrence rules rather than one with two occurrences: the client keeps fetching while the workload is parked, and the second application must be awaited before the consumer closes (an idle incremental Fetch names no partition and cannot match, so a Fetch already in flight can deliver offset 1 unfaulted; the faults then hit the following Fetches).
            var first=new RuleId("fetch-error"); var second=new RuleId("fetch-error-2");
            boundary("primed",true,offset("before"),
                    new Step.Inject(new FaultRule(first,RequestSelector.of(KafkaApiKey.of(1),topic,0,new Occurrence(1,OccurrenceScope.CLUSTER,1)),RequestPhase.BEFORE_APPLY,new RuleAction.ReturnError(KafkaErrorCode.of(error)))),
                    new Step.Inject(new FaultRule(second,RequestSelector.of(KafkaApiKey.of(1),topic,0,new Occurrence(2,OccurrenceScope.CLUSTER,1)),RequestPhase.BEFORE_APPLY,new RuleAction.ReturnError(KafkaErrorCode.of(error)))));
            write(1); poll("reader",1,2,60000);
            boundary("recovered",true,new Step.AwaitFaultApplied(first,Duration.ofSeconds(10)),new Step.AwaitFaultApplied(second,Duration.ofSeconds(20)),offset("after"));
            actions.add(new Close("reader"));
            assertions.add(new FaultAppliedAssertion(first,1));
            assertions.add(new FaultAppliedAssertion(second,1));
            assertions.add(new PartitionTrafficOracle(KafkaApiKey.of(1),p,"before","after",2,40,OptionalInt.empty(),false,Set.of()));
            if(id.equals(FENCED)) {
                actors.add(Actor.wire("wire")); actions.add(new Open("wire")); actions.add(new WireConnect("wire",0,20000));
                var list=new RuleId("list-offsets-error");
                boundary("raw-offset",false,new Step.Inject(new FaultRule(list,new RequestSelector(KafkaApiKey.of(2),Optional.empty(),Optional.empty(),new Occurrence(1,OccurrenceScope.CLUSTER)),RequestPhase.BEFORE_APPLY,new RuleAction.ReturnError(KafkaErrorCode.of(error)))));
                actions.add(new WirePartitionRead("wire",0,PartitionReadOperation.LIST_OFFSETS,7,-1,20000)); wire.partitionRead(ActionRef.generated(actions.size()),error); actions.add(new Close("wire"));
                assertions.add(new FaultAppliedAssertion(list,1));
            }
            description="The same directly assigned consumer recovers from two scoped Fetch errors "+error+", delivers the next record at offset 1 without surfaced errors, and does not loop (at most 40 attributed Fetches).";
        }
        actions.add(new Close("writer")); steps.add(new Step.AwaitWorkload());
        steps.add(new Step.Witness("durable",new StateRequest(new StateQuery.LogRead(p,end+1,ReadIsolation.READ_UNCOMMITTED),ConsistencyGuarantee.UNORDERED),Step.WitnessTiming.AFTER_WORKLOAD));
        var records=new ArrayList<StateValue.LogRecord>(); for(int i=start;i<end;i++) records.add(new StateValue.LogRecord(i,null,("r"+i).getBytes(StandardCharsets.UTF_8)));
        assertions.add(new ExactLogOracle(WitnessRef.log("durable"),p,start,end,records));
        wire.oracle().ifPresent(assertions::add);
        answers.oracle().ifPresent(assertions::add);
        var scenario=new Scenario(id,new ClusterSpecification(2,List.of(new TopicSpec(topic,1)),KafkaTarget.of(3,7)),Set.of(),steps,assertions,Duration.ofMinutes(5));
        return new Catalogue.Entry(id,"1",description,scenario,List.of(TOPIC),Map.of("topic",topic),topic,"",List.of(description),Optional.of(PlanBuilder.generated(topic,actors,actions)));
    }
    private void write(int i) { actions.add(new Produce("writer",List.of(new ActorWorkload.Record(new Fixed(0),"r"+i)))); }
    private void open(String id,ResetPolicy reset,int bytes) { actions.add(new OpenDirectConsumer(id,List.of(new DirectPartition(0,0)),reset,bytes)); }
    private void poll(String id,int start,int end,int timeout) { actions.add(new PollRecords(id,end-start,timeout)); answers.delivered(ActionRef.generated(actions.size()),ActionAnswers.run(0,start,end,i->"r"+i)); }
    private void offsets(int earliest,int latest) {
        actors.add(Actor.wire("wire")); actions.add(new Open("wire")); actions.add(new WireConnect("wire",0,20000));
        actions.add(new WireListOffset("wire",0,7,-2,20000)); wire.listOffset(ActionRef.generated(actions.size()),earliest); actions.add(new WireListOffset("wire",0,7,-1,20000)); wire.listOffset(ActionRef.generated(actions.size()),latest); actions.add(new Close("wire"));
    }
    private void boundary(String name,boolean live,Step... body) {
        actions.add(new Checkpoint(name)); steps.add(new Step.AwaitWorkloadCheckpoint(name,live?Step.CheckpointMode.LIVE_CONTROL_LANE:Step.CheckpointMode.QUIESCENT)); steps.addAll(List.of(body)); steps.add(new Step.ResumeWorkload(name));
    }
    private Step.Witness offset(String name) { return new Step.Witness(name,new StateRequest(new StateQuery.PartitionOffsets(Set.of(p)),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED); }
}
