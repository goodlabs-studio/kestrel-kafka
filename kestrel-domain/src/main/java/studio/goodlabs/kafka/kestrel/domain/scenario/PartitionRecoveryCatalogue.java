// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;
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
import static studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation.*;

/** Producer recovery and exact partition error relay. All stimuli and backend verdicts are definition-owned. */
final class PartitionRecoveryCatalogue {
    static final String PLAIN_ROLL="produce.acks-all-plain-rolls", IDEMPOTENT_ROLL="produce.acks-all-idempotent-rolls",
        REPEATED="produce.repeated-leader-flips", UNKNOWN="produce.unknown-producer-recovery", OVERSIZED="produce.oversized-terminal",
        FENCED="fetch.fenced-epoch-relay", FUTURE="fetch.future-epoch-relay", GZIP="produce.compressed-leader-roll-gzip", SNAPPY="produce.compressed-leader-roll-snappy", LZ4="produce.compressed-leader-roll-lz4", ZSTD="produce.compressed-leader-roll-zstd";
    static final List<String> IDS=List.of(PLAIN_ROLL,IDEMPOTENT_ROLL,REPEATED,UNKNOWN,OVERSIZED,FENCED,FUTURE,GZIP,SNAPPY,LZ4,ZSTD);
    private static final Fragment.Parameter TOPIC=Fragment.Parameter.string("topic","[A-Za-z][A-Za-z0-9_-]{0,63}",Optional.of("orders"));
    private final String topic; private final TopicPartition partition;
    private final List<Action> actions=new ArrayList<>();    private final WireExpectations wire=new WireExpectations(); private final List<Step> steps=new ArrayList<>(); private final List<Assertion> assertions=new ArrayList<>(); private final ActionAnswers answers=new ActionAnswers();
    private final ReadExpectations reads=new ReadExpectations();
    private final List<Actor> actors=new ArrayList<>(); private final List<String> values=new ArrayList<>();
    private PartitionRecoveryCatalogue(String topic) {this.topic=topic;partition=new TopicPartition(topic,0);}
    static Catalogue.Entry instantiate(String id,Map<String,String> args) {return new PartitionRecoveryCatalogue(Fragment.binding(List.of(TOPIC),args).apply("${topic}")).build(id);}
    private Catalogue.Entry build(String id) {
        boolean roll=Set.of(PLAIN_ROLL,IDEMPOTENT_ROLL,REPEATED).contains(id);
        var spec=new TopicSpec(topic,1); if(id.equals(OVERSIZED)) spec=spec.withConfig("max.message.bytes","2000");
        int codec=List.of(GZIP,SNAPPY,LZ4,ZSTD).indexOf(id)+1;
        actors.add(codec>0?new Actor("writer",Role.IDEMPOTENT_PRODUCER,"",false,1,"","",codec):id.equals(PLAIN_ROLL)?Actor.producer("writer",1):Actor.idempotentProducer("writer"));
        steps.add(new Step.Mutate(new ClusterMutation.MoveLeader(partition,new BrokerId(0))));
        steps.add(new Step.StartWorkload()); actions.add(new Open("writer")); actions.add(new Metadata("writer"));
        String description;
        if(roll) {
            write("warm"); int total=id.equals(REPEATED)?140:60, rolls=id.equals(REPEATED)?6:3;
            at("warm",offset("warm")); int start=0;
            for(int segment=0;segment<=rolls;segment++) {
                if(segment>0) at("move-"+segment,topology("before-"+segment),new Step.Mutate(new ClusterMutation.MoveLeader(partition,new BrokerId(segment%2))),topology("after-"+segment));
                int end=segment==rolls?total:(segment+1)*total/(rolls+1);
                // Bound the outstanding window to four as in the source workload. Every callback is checked in order.
                for(int i=start;i<end;) {
                    var batch=new ArrayList<ActorWorkload.Record>();
                    for(int j=0;j<4 && i<end;j++,i++) {String v=String.format(java.util.Locale.ROOT,"v%04d",i);values.add(v);batch.add(record(v));}
                    actions.add(new QueueProduce("writer",batch)); actions.add(new AwaitAcks("writer",60000));answers.allAcknowledged(ActionRef.generated(actions.size()));
                }
                if(segment>0) {
                    at("segment-"+segment,topology("terminal-"+segment));
                    assertions.add(new TopologyRecoveryOracle(partition,Optional.empty(),"before-"+segment,"after-"+segment,"terminal-"+segment));
                }
                start=end;
            }
            at("finished",offset("finished"));
            assertions.add(new PartitionTrafficOracle(KafkaApiKey.of(0),partition,"warm","finished",1,Integer.MAX_VALUE,OptionalInt.empty(),true,id.equals(REPEATED)?Set.of(0):Set.of(0,6)));
            description="Bounded asynchronous "+(id.equals(PLAIN_ROLL)?"plain":"idempotent")+" producer across "+rolls+" leader moves: ordered acknowledgements, acks=all, traffic on each new leader and exact durable log.";
        } else if(codec>0) {
            write("00-"+"compressible-".repeat(120));var rule=new RuleId("compressed-leader-move");
            at("before",offset("before"),topology("leader-before"),new Step.Inject(new FaultRule(rule,RequestSelector.of(KafkaApiKey.of(0),topic,0,new Occurrence(1,OccurrenceScope.CLUSTER)),RequestPhase.BEFORE_APPLY,new RuleAction.ApplyMutation(new ClusterMutation.MoveLeader(partition,new BrokerId(1))))));
            write("01-"+"compressible-".repeat(120));at("moved",topology("leader-after"));
            for(int i=2;i<6;i++)write(String.format(java.util.Locale.ROOT,"%02d-",i)+"compressible-".repeat(120));
            at("finished",offset("finished"),topology("leader-final"));
            assertions.add(new FaultAppliedAssertion(rule,1));
            assertions.add(new CompressionRetryOracle(partition,"before","finished",codec,0));
            assertions.add(new PartitionTrafficOracle(KafkaApiKey.of(0),partition,"before","finished",6,Integer.MAX_VALUE,OptionalInt.empty(),true,Set.of(0,6)));
            assertions.add(new TopologyRecoveryOracle(partition,Optional.empty(),"leader-before","leader-after","leader-final"));
            actions.add(new Readback(studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation.READ_UNCOMMITTED,ActorWorkload.ReadExtent.of(java.util.stream.IntStream.range(0,values.size()).mapToObj(i->new Catalogue.ExpectedRecord(0,i,null,values.get(i))).toList())));reads.readback(ActionRef.generated(actions.size()),studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation.READ_UNCOMMITTED,java.util.stream.IntStream.range(0,values.size()).mapToObj(i->new Catalogue.ExpectedRecord(0,i,null,values.get(i))).toList());
            description="Request-triggered native leader move preserves codec "+codec+", retry batch identity and exact record values.";
        } else if(id.equals(UNKNOWN)) {
            write("r0");write("r1");write("r2");var rule=new RuleId("unknown-producer");
            at("before",offset("before"),new Step.Inject(new FaultRule(rule,RequestSelector.of(KafkaApiKey.of(0),topic,0,new Occurrence(1,OccurrenceScope.CLUSTER)),RequestPhase.BEFORE_APPLY,new RuleAction.ReturnError(KafkaErrorCode.of(59)))));
            write("post-fault");at("recovered",offset("recovered"));write("after");
            assertions.add(new ProducerReinitializationOracle(partition,rule,"before","recovered",4));
            description="Warm idempotent producer recovers from UNKNOWN_PRODUCER_ID through a bounded retry, keeping identity or reinitializing with sequence zero, then continues without duplicates.";
        } else if(id.equals(OVERSIZED)) {
            write("small");at("before",offset("before"));
            // Deterministically generate high-entropy ASCII: compressible patterns would not reach the topic's limit.
            var random=new java.util.Random(0x5eeda11L); var payload=new StringBuilder();
            for(int i=0;i<6000;i++) payload.append((char)(33+random.nextInt(94)));
            actions.add(new ProduceAttempt("writer",record(payload.toString()),30000,0));answers.outcome(ActionRef.generated(actions.size()),ActionAnswerOracle.AttemptOutcome.ERROR_CODES,Set.of(10));
            // The bounded read window proves that no extra record becomes visible and keeps the terminal retry observation open.
            actions.add(new ReadValuesWindow(0,READ_UNCOMMITTED,3000));reads.window(ActionRef.generated(actions.size()),READ_UNCOMMITTED,"",0,List.of("small"));
            at("rejected",offset("rejected"));
            assertions.add(new PartitionTrafficOracle(KafkaApiKey.of(0),partition,"before","rejected",1,1,OptionalInt.empty(),true,Set.of(10)));
            assertions.add(new StateInvariantOracle("oversized record was not appended",List.of(new StateInvariant.EndOffset("rejected",partition,Comparison.EXACTLY,1))));
            write("next");description="A real topic max.message.bytes limit rejects a high-entropy record once; same producer resumes and no oversized record is stored.";
        } else {
            boolean fenced=id.equals(FENCED);write(fenced?"prime":"seed");actors.add(Actor.wire("wire"));actions.add(new Open("wire"));actions.add(new WireConnect("wire",0,20000));
            if(fenced) {
                actions.add(new WirePartitionRead("wire",0,PartitionReadOperation.FETCH,12,-1,20000)); wire.partitionRead(ActionRef.generated(actions.size()),0);
                at("before",offset("before"),new Step.Mutate(new ClusterMutation.MoveLeader(partition,new BrokerId(0))));
                actions.add(new WirePartitionRead("wire",0,PartitionReadOperation.FETCH,12,0,20000)); wire.partitionRead(ActionRef.generated(actions.size()),74);
                at("fenced",offset("fenced"));
                assertions.add(new PartitionTrafficOracle(KafkaApiKey.of(1),partition,"before","fenced",1,1,OptionalInt.of(0),false,Set.of(74)));
                actions.add(new WirePartitionRead("wire",0,PartitionReadOperation.FETCH,12,-1,20000)); wire.partitionRead(ActionRef.generated(actions.size()),0);
            } else {
                at("before",offset("before"));
                actions.add(new WirePartitionRead("wire",0,PartitionReadOperation.FETCH,12,1000000,20000)); wire.partitionRead(ActionRef.generated(actions.size()),75);
                actions.add(new WirePartitionRead("wire",0,PartitionReadOperation.LIST_OFFSETS,7,1000000,20000)); wire.partitionRead(ActionRef.generated(actions.size()),75);
                at("future",offset("future"));
                assertions.add(new PartitionTrafficOracle(KafkaApiKey.of(1),partition,"before","future",1,1,OptionalInt.of(0),false,Set.of(75)));
                // ListOffsets has topic attribution but not partition attribution in the current backend trace. Its exact client response is checked by the binding.
            }
            actions.add(new Close("wire")); actions.add(new Readback(studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation.READ_UNCOMMITTED,ActorWorkload.ReadExtent.of(List.of(new Catalogue.ExpectedRecord(0,0,null,values.get(0))))));reads.readback(ActionRef.generated(actions.size()),studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation.READ_UNCOMMITTED,List.of(new Catalogue.ExpectedRecord(0,0,null,values.get(0))));
            description=fenced?"Native same-leader epoch advance: stale Fetch error is relayed, epoch-free Fetch succeeds and a normal consumer reads the record.":"Future epoch on exact Fetch and ListOffsets is relayed from the actual leader; normal consumer reads the record afterwards.";
        }
        actions.add(new Close("writer"));steps.add(new Step.AwaitWorkload());
        steps.add(new Step.Witness("complete-log",new StateRequest(new StateQuery.LogRead(partition,values.size()+1,READ_UNCOMMITTED),ConsistencyGuarantee.UNORDERED),Step.WitnessTiming.AFTER_WORKLOAD));
        assertions.add(new LogValuesOracle("complete-log",partition,values,Set.of()));
        steps.add(new Step.Witness("complete-offset",new StateRequest(new StateQuery.PartitionOffsets(Set.of(partition)),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.AFTER_WORKLOAD));
        assertions.add(new StateInvariantOracle("no missing or extra appends",List.of(new StateInvariant.EndOffset("complete-offset",partition,Comparison.EXACTLY,values.size()))));
        reads.oracle(topic).ifPresent(assertions::add);
        wire.oracle().ifPresent(assertions::add);
        answers.oracle().ifPresent(assertions::add);
        var scenario=new Scenario(id,new ClusterSpecification(2,List.of(spec),KafkaTarget.of(3,7)),Set.of(),steps,assertions,Duration.ofMinutes(6));
        return new Catalogue.Entry(id,"1",description,scenario,List.of(TOPIC),Map.of("topic",topic),topic,"",List.of(description),Optional.of(PlanBuilder.generated(topic,actors,actions)));
    }
    private ActorWorkload.Record record(String v) {return new ActorWorkload.Record(new Fixed(0),v);}
    private void write(String v) {values.add(v);actions.add(new Produce("writer",List.of(record(v)),45000));}
    private void at(String n,Step... inside) {actions.add(new Checkpoint(n));steps.add(new Step.AwaitWorkloadCheckpoint(n));steps.addAll(List.of(inside));steps.add(new Step.ResumeWorkload(n));}
    private Step.Witness offset(String n) {return new Step.Witness(n,new StateRequest(new StateQuery.PartitionOffsets(Set.of(partition)),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED);}
    private Step.Witness topology(String n) {return new Step.Witness(n,new StateRequest(StateQuery.Topology.ofTopics(topic),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED);}
}
