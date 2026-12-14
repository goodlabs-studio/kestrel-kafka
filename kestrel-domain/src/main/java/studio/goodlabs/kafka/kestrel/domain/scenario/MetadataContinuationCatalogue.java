// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package studio.goodlabs.kafka.kestrel.domain.scenario;

import studio.goodlabs.kafka.kestrel.domain.assertion.ActionAnswerOracle;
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

/** Response-only Metadata anomalies: no patch is treated as an actual topology change. */
final class MetadataContinuationCatalogue {
    static final String ELECTION="metadata.election-window", OFFLINE="metadata.offline-replica-routing", UNAVAILABLE="metadata.leader-unavailable-recovery", STALE="produce.stale-leader-answer", OFFSET="fetch.latest-offset-election", DIRECTORY="metadata.broker-directory-omission";
    static final List<String> IDS=List.of(ELECTION,OFFLINE,UNAVAILABLE,STALE,OFFSET,DIRECTORY);
    private static final Fragment.Parameter TOPIC=Fragment.Parameter.string("topic","[A-Za-z][A-Za-z0-9_-]{0,63}",Optional.of("orders"));
    private final String topic;
    private final TopicPartition p;
    private final List<Actor> actors=new ArrayList<>();
    private final List<Action> actions=new ArrayList<>();
    private final List<Step> steps=new ArrayList<>();
    private final List<Assertion> assertions=new ArrayList<>();
    private final ActionAnswers answers=new ActionAnswers();
    private final ReadExpectations reads=new ReadExpectations();
    private MetadataContinuationCatalogue(String topic){this.topic=topic;p=new TopicPartition(topic,0);}
    static Catalogue.Entry instantiate(String id,Map<String,String> args){return new MetadataContinuationCatalogue(Fragment.binding(List.of(TOPIC),args).apply("${topic}")).build(id);}
    /** A directory patch changes answers, not the backend's independently witnessed topology. */
    private Catalogue.Entry directory(){
        String other=topic+"-other";var q=new TopicPartition(other,0);var md=new RuleId("broker-omitted");
        actors.add(Actor.profiledProducer("writer",new ProducerProfile(60000,30000,10000,1000)));actors.add(Actor.wire("wire"));
        steps.add(new Step.Mutate(new ClusterMutation.MoveLeader(p,new BrokerId(0))));steps.add(new Step.Mutate(new ClusterMutation.MoveLeader(q,new BrokerId(1))));steps.add(new Step.StartWorkload());
        actions.add(new Open("wire"));actions.add(new WireMetadata("wire",topic,12,15000));answers.metadata(ActionRef.generated(actions.size()),0,List.of(new ActionAnswerOracle.MetadataPartition(0,0,OptionalInt.of(0),List.of(),List.of())),List.of());actions.add(new WireMetadata("wire",other,12,15000));answers.metadata(ActionRef.generated(actions.size()),0,List.of(new ActionAnswerOracle.MetadataPartition(0,0,OptionalInt.of(1),List.of(),List.of())),List.of());
        actions.add(new Open("writer"));directoryWrite(topic,"a-before");directoryWrite(other,"b-before");
        boundary("omit",false,directoryTopology("topology-before",other),directoryOffsets("before",q),new Step.Inject(new FaultRule(md,new RequestSelector(KafkaApiKey.of(3),Optional.empty(),Optional.empty(),Occurrence.persistent(1,OccurrenceScope.CLUSTER)),RequestPhase.BEFORE_SEND,new RuleAction.PatchResponse(List.of(new ResponsePatch.DropBroker(1),new ResponsePatch.SetPartitionLeader(other,0,-1),new ResponsePatch.SetPartitionError(other,0,KafkaErrorCode.of(5)))))));
        for(int i=0;i<3;i++){actions.add(new WireMetadata("wire",other,12,15000));answers.metadata(ActionRef.generated(actions.size()),0,List.of(new ActionAnswerOracle.MetadataPartition(0,5,OptionalInt.of(-1),List.of(),List.of())),List.of(1));}
        steps.add(new Step.AwaitFaultApplied(md,Duration.ofSeconds(10)));directoryWrite(topic,"a-during");
        boundary("restore",false,directoryTopology("topology-during",other),directoryOffsets("during",q),new Step.DisarmFault(md));
        actions.add(new WireMetadata("wire",other,12,15000));answers.metadata(ActionRef.generated(actions.size()),0,List.of(new ActionAnswerOracle.MetadataPartition(0,0,OptionalInt.of(1),List.of(),List.of())),List.of());directoryWrite(other,"b-after");actions.add(new Close("writer"));actions.add(new Close("wire"));
        actions.add(new ReadValuesWindow(0,ReadIsolation.READ_UNCOMMITTED,20000,"healthy-log",topic));reads.agreesWithLog(ActionRef.generated(actions.size()),ReadIsolation.READ_UNCOMMITTED,topic,0,"healthy-log");actions.add(new ReadValuesWindow(0,ReadIsolation.READ_UNCOMMITTED,20000,"omitted-log",other));reads.agreesWithLog(ActionRef.generated(actions.size()),ReadIsolation.READ_UNCOMMITTED,other,0,"omitted-log");
        boundary("done",false,directoryTopology("topology-after",other),directoryOffsets("after",q),new Step.Witness("healthy-log",StateRequest.unordered(new StateQuery.LogRead(p,8,ReadIsolation.READ_UNCOMMITTED)),Step.WitnessTiming.WHEN_REACHED),new Step.Witness("omitted-log",StateRequest.unordered(new StateQuery.LogRead(q,8,ReadIsolation.READ_UNCOMMITTED)),Step.WitnessTiming.WHEN_REACHED));steps.add(new Step.AwaitWorkload());
        var inv=new ArrayList<StateInvariant>();for(String w:List.of("topology-before","topology-during","topology-after")){inv.add(new StateInvariant.LeaderIs(w,p,0));inv.add(new StateInvariant.LeaderIs(w,q,1));}inv.add(new StateInvariant.TopicIdentityUnchanged("topology-before","topology-after",topic));inv.add(new StateInvariant.TopicIdentityUnchanged("topology-before","topology-after",other));inv.add(new StateInvariant.EndOffset("during",p,Comparison.EXACTLY,2));inv.add(new StateInvariant.EndOffset("during",q,Comparison.EXACTLY,1));inv.add(new StateInvariant.EndOffset("after",q,Comparison.EXACTLY,2));
        assertions.add(new StateInvariantOracle("directory omission leaves actual topology and healthy writes intact",inv));assertions.add(new PartitionTrafficOracle(KafkaApiKey.of(0),p,"before","during",1,Integer.MAX_VALUE,OptionalInt.of(0),true,Set.of(0)));assertions.add(new PartitionTrafficOracle(KafkaApiKey.of(0),q,"during","after",1,Integer.MAX_VALUE,OptionalInt.of(1),true,Set.of(0)));assertions.add(new LogValuesOracle("healthy-log",p,List.of("a-before","a-during"),Set.of()));assertions.add(new LogValuesOracle("omitted-log",q,List.of("b-before","b-after"),Set.of()));
        String description="Three exact Metadata v12 responses omit a broker and advertise its partition without a leader. The same plain native producer writes to the healthy topic while the persistent response patch is armed, then writes to the omitted broker's topic after withdrawal. Independent unchanged leaders and exact logs distinguish directory omission from actual broker retirement.";
        reads.oracle(topic).ifPresent(assertions::add);
        answers.oracle().ifPresent(assertions::add);
        var scenario=new Scenario(DIRECTORY,new ClusterSpecification(2,List.of(new TopicSpec(topic,1),new TopicSpec(other,1)),KafkaTarget.of(3,7)),Set.of(),steps,assertions,Duration.ofMinutes(7));return new Catalogue.Entry(DIRECTORY,"1",description,scenario,List.of(TOPIC),Map.of("topic",topic),topic,"",List.of(description),Optional.of(PlanBuilder.generated(topic,actors,actions)));
    }
    private void directoryWrite(String name,String value){actions.add(new ProduceAttempt("writer",new ActorWorkload.Record(new Fixed(0),value),60000,0,name));answers.outcome(ActionRef.generated(actions.size()),ActionAnswerOracle.AttemptOutcome.SUCCESS,Set.of());}
    private Step.Witness directoryTopology(String name,String other){return new Step.Witness(name, new StateRequest(new StateQuery.Topology(Set.of(topic,other),Set.of()),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED);}
    private Step.Witness directoryOffsets(String name,TopicPartition other){return new Step.Witness(name,new StateRequest(new StateQuery.PartitionOffsets(Set.of(p,other)),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED);}
    private Catalogue.Entry build(String id){
        if(id.equals(DIRECTORY))return directory();
        steps.add(new Step.Mutate(new ClusterMutation.MoveLeader(p,new BrokerId(0))));
        if(id.equals(OFFSET)) {
            steps.add(new Step.PrepareObservation(new RuleId("first-fetch"),RequestSelector.of(KafkaApiKey.of(1),topic,0,new Occurrence(1,OccurrenceScope.CLUSTER))));
            // The only actor that resolves a starting offset is the latest reader. ListOffsets has no topic/partition selector cell.
            steps.add(new Step.Inject(new FaultRule(new RuleId("offset-unavailable"),new RequestSelector(KafkaApiKey.of(2),Optional.empty(),Optional.empty(),new Occurrence(1,OccurrenceScope.CLUSTER,2)),RequestPhase.BEFORE_APPLY,new RuleAction.ReturnError(KafkaErrorCode.of(78)))));
        }
        steps.add(new Step.StartWorkload());
        actors.add(id.equals(ELECTION)?Actor.producer("writer",5):id.equals(OFFLINE)||id.equals(OFFSET)?Actor.idempotentProducer("writer"):Actor.producer("writer",1));
        actions.add(new Open("writer")); actions.add(new Metadata("writer"));
        String description;
        var md=new RuleId("metadata-patch");
        if(id.equals(ELECTION)) {
            write("writer","prime",0);
            actors.add(Actor.wire("wire")); actions.add(new Open("wire"));
            probe("wire",0,0,List.of(),List.of(),List.of());
            // No actor is active while the patch is armed, so the checkpoint is quiescent; waiting for the applied fault
            // is not allowed inside a quiescent checkpoint, so it precedes the checkpoint that withdraws the patch.
            boundary("election",false,topology("actual-before"),patch(md,Occurrence.PERSISTENT,new ResponsePatch.SetPartitionLeader(topic,0,-1)));
            probe("wire",0,-1,List.of(),List.of(),List.of());
            steps.add(new Step.AwaitFaultApplied(md,Duration.ofSeconds(10)));
            boundary("observed-election",false,new Step.DisarmFault(md),topology("actual-after"),offsets("restored"));
            probe("wire",0,0,List.of(),List.of(),List.of());
            write("writer","after-election",20000); actions.add(new Close("wire"));
            boundary("done",false,offsets("done"));
            assertions.add(new StateInvariantOracle("Metadata patch does not change actual leader",List.of(new StateInvariant.LeaderIs("actual-before",p,0),new StateInvariant.LeaderIs("actual-after",p,0))));
            assertions.add(new PartitionTrafficOracle(KafkaApiKey.of(0),p,"restored","done",1,Integer.MAX_VALUE,OptionalInt.of(0),false,Set.of(0)));
            description="A persistent Metadata response patch advertises no leader. Exact named Metadata on a retained socket observes -1; after acknowledged withdrawal truthful Metadata returns and the same producer succeeds within 20 seconds on the independently witnessed unchanged leader.";
        } else if(id.equals(OFFLINE)) {
            write("writer","before",0);
            actors.add(Actor.wire("wire")); actions.add(new Open("wire"));
            boundary("patch",false,topology("actual-before"),offsets("before"),patch(md,Occurrence.PERSISTENT,new ResponsePatch.AppendPartitionReplicas(topic,0,List.of(7)),new ResponsePatch.SetOfflineReplicas(topic,0,List.of(7))));
            probe("wire",0,0,List.of(7),List.of(7),List.of(7));
            for(int i=0;i<3;i++)write("writer","during-"+i,0);
            actors.add(Actor.directConsumer("reader")); actions.add(new OpenDirectConsumer("reader",List.of(new DirectPartition(0,0)),ResetPolicy.EARLIEST,0));
            actions.add(new PollRecords("reader",4,30000));answers.delivered(ActionRef.generated(actions.size()),List.of(ActionAnswers.at(0,0,"before"),ActionAnswers.at(0,1,"during-0"),ActionAnswers.at(0,2,"during-1"),ActionAnswers.at(0,3,"during-2")));
            actions.add(new Close("reader"));actions.add(new Close("wire"));
            steps.add(new Step.AwaitFaultApplied(md,Duration.ofSeconds(10)));
            boundary("done",false,topology("actual-after"),offsets("done"));
            assertions.add(new StateInvariantOracle("offline follower does not change actual leader",List.of(new StateInvariant.LeaderIs("actual-before",p,0),new StateInvariant.LeaderIs("actual-after",p,0),new StateInvariant.EndOffset("done",p,Comparison.EXACTLY,4))));
            assertions.add(new PartitionTrafficOracle(KafkaApiKey.of(0),p,"before","done",3,Integer.MAX_VALUE,OptionalInt.of(0),true,Set.of(0)));
            description="Persistent Metadata replies name a nonexistent replica and offline replica 7 without a partition error. The same native idempotent producer continues and a fresh direct consumer reads all four exact records while the patch is still armed; independent topology and log prove the healthy leader and durable data.";
        } else if(id.equals(OFFSET)) {
            for(int i=0;i<3;i++)write("writer","old"+i,0);
            boundary("seeded",false,offsets("seeded"));
            actors.add(Actor.directConsumer("reader"));actions.add(new OpenDirectConsumer("reader",List.of(new DirectPartition(0,-1)),ResetPolicy.EARLIEST,0));
            actions.add(new AwaitDirectFetch("reader",45000));
            boundary("first-fetch-written",true,new Step.AwaitFaultApplied(new RuleId("offset-unavailable"),Duration.ofSeconds(30)),new Step.AwaitObservation(new RuleId("first-fetch"),Optional.of(Duration.ofSeconds(45))),offsets("ready"));
            write("writer","new",20000);
            actions.add(new PollRecords("reader",1,30000));answers.delivered(ActionRef.generated(actions.size()),List.of(ActionAnswers.at(0,3,"new")));actions.add(new Close("reader"));
            actors.add(Actor.directConsumer("check"));actions.add(new OpenDirectConsumer("check",List.of(new DirectPartition(0,3)),ResetPolicy.EARLIEST,0));
            actions.add(new PollRecords("check",1,20000));answers.delivered(ActionRef.generated(actions.size()),List.of(ActionAnswers.at(0,3,"new")));actions.add(new Close("check"));
            boundary("done",false,offsets("done"));
            assertions.add(new FaultAppliedAssertion(new RuleId("offset-unavailable"),2));
            assertions.add(new StateInvariantOracle("end position before and after new record",List.of(new StateInvariant.EndOffset("ready",p,Comparison.EXACTLY,3),new StateInvariant.EndOffset("done",p,Comparison.EXACTLY,4))));
            assertions.add(new PartitionResponseWindowOracle(KafkaApiKey.of(2),p,"seeded","ready",OptionalInt.empty(),78,2,2));
            description="A directly assigned native consumer resolves latest through two actual OFFSET_NOT_AVAILABLE responses. Its first Fetch write and independently observed Fetch admission precede Produce; the same reader then gets exactly offset 3, and a separate fixed-offset reader and the independent log corroborate the result.";
        } else if(id.equals(STALE)) {
            write("writer","warm",0);
            var hold=new RuleId("stale-answer");
            boundary("armed",false,offsets("warm"),new Step.Inject(new FaultRule(hold,RequestSelector.of(KafkaApiKey.of(0),topic,0,new Occurrence(1,OccurrenceScope.CLUSTER)),RequestPhase.BEFORE_APPLY,new RuleAction.HoldRequest(Optional.empty(),Optional.of(KafkaErrorCode.of(6))))));
            actions.add(new QueueProduce("writer",List.of(new ActorWorkload.Record(new Fixed(0),"stale-victim"))));
            boundary("held",true,new Step.AwaitHold(hold),offsets("held"),new Step.Mutate(new ClusterMutation.MoveLeader(p,new BrokerId(1)),Step.MutationTiming.DURING_WORKLOAD));
            actors.add(Actor.producer("fresh",1));actions.add(new Open("fresh"));write("fresh","learn-new-leader",20000);
            boundary("learned",true,offsets("learned"),new Step.ReleaseHold(hold));
            actions.add(new AwaitAcks("writer",60000));answers.allAcknowledged(ActionRef.generated(actions.size()));
            boundary("retried",false,offsets("retried"));
            write("fresh","after-release",20000);actions.add(new Close("fresh"));
            actions.add(new Readback(studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation.READ_UNCOMMITTED,ActorWorkload.ReadExtent.of(List.of(new Catalogue.ExpectedRecord(0,0,null,"warm"),new Catalogue.ExpectedRecord(0,1,null,"learn-new-leader"),new Catalogue.ExpectedRecord(0,2,null,"stale-victim"),new Catalogue.ExpectedRecord(0,3,null,"after-release")))));reads.readback(ActionRef.generated(actions.size()),studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation.READ_UNCOMMITTED,List.of(new Catalogue.ExpectedRecord(0,0,null,"warm"),new Catalogue.ExpectedRecord(0,1,null,"learn-new-leader"),new Catalogue.ExpectedRecord(0,2,null,"stale-victim"),new Catalogue.ExpectedRecord(0,3,null,"after-release")));
            boundary("done",false,offsets("done"),topology("final-leader"));
            assertions.add(new FaultAppliedAssertion(hold,1));
            assertions.add(new StateInvariantOracle("victim is unapplied until the stale answer is released",List.of(new StateInvariant.EndOffset("held",p,Comparison.EXACTLY,1),new StateInvariant.EndOffset("learned",p,Comparison.EXACTLY,2),new StateInvariant.LeaderIs("final-leader",p,1))));
            assertions.add(new PartitionResponseWindowOracle(KafkaApiKey.of(0),p,"warm","held",OptionalInt.of(0),6,1,1));
            assertions.add(new PartitionTrafficOracle(KafkaApiKey.of(0),p,"retried","done",1,Integer.MAX_VALUE,OptionalInt.of(1),true,Set.of(0)));
            description="Hold a native Produce before application and answer it with NOT_LEADER_OR_FOLLOWER only after the fresh producer has learned the successor. Require the actual stale error, the victim's native acknowledgement, subsequent routing to the successor and all four durable records in order.";
        } else if(id.equals(UNAVAILABLE)) {
            write("writer","r0",0);
            actors.add(Actor.directConsumer("reader")); actions.add(new OpenDirectConsumer("reader",List.of(new DirectPartition(0,0)),ResetPolicy.EARLIEST,0));
            actions.add(new PollRecords("reader",1,30000));answers.delivered(ActionRef.generated(actions.size()),List.of(ActionAnswers.at(0,0,"r0")));
            var prod=new RuleId("produce-unavailable");var fetch=new RuleId("fetch-unavailable");
            boundary("faults",true,offsets("before"),patch(md,2,new ResponsePatch.SetPartitionLeader(topic,0,-1),new ResponsePatch.SetPartitionError(topic,0,KafkaErrorCode.of(5))),error(prod,0),error(fetch,1));
            actors.add(Actor.producer("fresh",1)); actions.add(new Open("fresh"));
            write("fresh","r1",60000);
            actions.add(new PollRecords("reader",1,45000));answers.delivered(ActionRef.generated(actions.size()),List.of(ActionAnswers.at(0,1,"r1")));
            boundary("recovered",true,new Step.AwaitFaultApplied(md,Duration.ofSeconds(5)),new Step.AwaitFaultApplied(prod,Duration.ofSeconds(5)),new Step.AwaitFaultApplied(fetch,Duration.ofSeconds(5)),offsets("after"));
            actions.add(new Close("fresh"));actions.add(new Close("reader"));
            assertions.add(new FaultAppliedAssertion(md,2));assertions.add(new FaultAppliedAssertion(prod,1));assertions.add(new FaultAppliedAssertion(fetch,1));
            assertions.add(new CountOracle(KafkaApiKey.of(3),CountOracle.Target.REQUESTS,Comparison.AT_MOST,25,"before","after"));
            assertions.add(new PartitionTrafficOracle(KafkaApiKey.of(0),p,"before","after",2,6,OptionalInt.empty(),true,Set.of(5,0)));
            assertions.add(new PartitionResponseWindowOracle(KafkaApiKey.of(1),p,"before","after",OptionalInt.empty(),5,1));
            description="A native non-idempotent producer and long-lived direct consumer recover after two Metadata partition LEADER_NOT_AVAILABLE patches and one Produce and Fetch refusal. Applied fault evidence, response attribution, the original 25 Metadata/6 Produce ceilings and the exact durable log distinguish recovery from a retry storm.";
        } else throw new IllegalArgumentException("unknown metadata recovery recipe");
        actions.add(new Close("writer"));steps.add(new Step.AwaitWorkload());
        steps.add(new Step.Witness("durable",new StateRequest(new StateQuery.LogRead(p,16,ReadIsolation.READ_UNCOMMITTED),ConsistencyGuarantee.UNORDERED),Step.WitnessTiming.AFTER_WORKLOAD));
        List<String> values=id.equals(ELECTION)?List.of("prime","after-election"):id.equals(OFFLINE)?List.of("before","during-0","during-1","during-2"):id.equals(STALE)?List.of("warm","learn-new-leader","stale-victim","after-release"):id.equals(OFFSET)?List.of("old0","old1","old2","new"):List.of("r0","r1");
        assertions.add(new LogValuesOracle("durable",p,values,Set.of()));
        reads.oracle(topic).ifPresent(assertions::add);
        answers.oracle().ifPresent(assertions::add);
        var scenario=new Scenario(id,new ClusterSpecification(2,List.of(new TopicSpec(topic,1)),KafkaTarget.of(3,7)),Set.of(),steps,assertions,Duration.ofMinutes(5));
        return new Catalogue.Entry(id,"1",description,scenario,List.of(TOPIC),Map.of("topic",topic),topic,"",List.of(description),Optional.of(PlanBuilder.generated(topic,actors,actions)));
    }
    private void write(String actor,String value,int timeout){actions.add(new Produce(actor,List.of(new ActorWorkload.Record(new Fixed(0),value)),timeout));}
    private void probe(String actor,int error,int leader,List<Integer> replicas,List<Integer> offline,List<Integer> absent){actions.add(new WireMetadata(actor,topic,12,15000));answers.metadata(ActionRef.generated(actions.size()),0,List.of(new ActionAnswerOracle.MetadataPartition(0,error,OptionalInt.of(leader),replicas,offline)),absent);}
    private Step.Inject patch(RuleId id,int times,ResponsePatch... patches){return new Step.Inject(new FaultRule(id,new RequestSelector(KafkaApiKey.of(3),Optional.of(topic),Optional.empty(),new Occurrence(1,OccurrenceScope.CLUSTER,times)),RequestPhase.BEFORE_SEND,new RuleAction.PatchResponse(List.of(patches))));}
    private Step.Inject error(RuleId id,int api){return new Step.Inject(new FaultRule(id,RequestSelector.of(KafkaApiKey.of(api),topic,0,new Occurrence(1,OccurrenceScope.CLUSTER)),RequestPhase.BEFORE_APPLY,new RuleAction.ReturnError(KafkaErrorCode.of(5))));}
    private void boundary(String n,boolean live,Step... inside){actions.add(new Checkpoint(n));steps.add(new Step.AwaitWorkloadCheckpoint(n,live?Step.CheckpointMode.LIVE_CONTROL_LANE:Step.CheckpointMode.QUIESCENT));steps.addAll(List.of(inside));steps.add(new Step.ResumeWorkload(n));}
    private Step.Witness topology(String n){return new Step.Witness(n,new StateRequest(new StateQuery.Topology(Set.of(topic),Set.of()),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED);}
    private Step.Witness offsets(String n){return new Step.Witness(n,new StateRequest(new StateQuery.PartitionOffsets(Set.of(p)),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED);}
}
