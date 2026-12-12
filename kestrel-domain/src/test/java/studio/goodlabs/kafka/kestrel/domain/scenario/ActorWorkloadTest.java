// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package studio.goodlabs.kafka.kestrel.domain.scenario;

import org.junit.jupiter.api.Test;
import java.util.List;
import static org.junit.jupiter.api.Assertions.*;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;

class ActorWorkloadTest {
    private static final Actor WRITER=Actor.producer("writer",5);
    private static final Actor MEMBER=Actor.consumer("member","group",true);
    private static final QueueProduce QUEUE=new QueueProduce("writer",List.of(new ActorWorkload.Record(new Fixed(0),"v")));
    /** Consumer timing and static membership are independent: timing alone is a dynamic member's profile; an instance id still needs its timing. */
    @Test void consumerTimingIsIndependentOfStaticMembership() {
        var dynamic=Actor.timedConsumer("member","group",10000,3000);
        assertEquals("",dynamic.instanceId());assertEquals(10000,dynamic.sessionTimeoutMillis());assertEquals(3000,dynamic.heartbeatMillis());
        var fixed=Actor.staticConsumer("member","group","instance",10000,3000);
        assertEquals("instance",fixed.instanceId());
        assertThrows(IllegalArgumentException.class,()->Actor.timedConsumer("member","group",10000,0));      // stated together
        assertThrows(IllegalArgumentException.class,()->Actor.timedConsumer("member","group",10000,10000));  // heartbeat below session
        assertThrows(IllegalArgumentException.class,()->Actor.timedConsumer("member","group",500,100));      // session below the minimum
        assertThrows(IllegalArgumentException.class,()->Actor.timedConsumer("member","group",120001,3000));  // session above the maximum
        assertThrows(IllegalArgumentException.class,()->Actor.staticConsumer("member","group","instance",0,0)); // a static member states its timing
        assertThrows(IllegalArgumentException.class,()->new Actor("member",Role.CONSUMER,"group",false,0,"","",0," ",10000,3000)); // a blank instance id
        assertThrows(IllegalArgumentException.class,()->new Actor("writer",Role.PRODUCER,"",false,1,"","",0,"",10000,3000)); // only a consumer has them
    }
    @Test void allCatalogueActorPlansValidateAgainstTheirScenario() {
        var entries=Catalogue.list().stream().filter(e->e.actorWorkload().isPresent()).toList();
        assertEquals(Catalogue.descriptors().stream().filter(d->d.workloadForm()==Catalogue.WorkloadForm.ACTOR_PLAN).count(),entries.size());
        for(var e:entries) {
            assertTrue(e.phases().isEmpty());
            e.actorWorkload().orElseThrow().validateTopics(e.scenario().cluster().topics());
            e.actorWorkload().orElseThrow().validateAgainst(e.scenario().steps(),e.actorWorkload().orElseThrow().partitionCount(e.scenario().cluster().topics()));
        }
    }
    @Test void recordKeysAndDirectOffsetsAreFirstClassActorContracts() {
        var absent=new ActorWorkload.Record(new Fixed(0),"v");
        var empty=new ActorWorkload.Record(new Fixed(0),"v","");
        assertNotEquals(absent,empty);
        assertTrue(PlanBuilder.legacy("t",List.of(WRITER),List.of(new Open("writer"),new Produce("writer",List.of(empty)),new Close("writer"))).requiresKeyedRecords());
        var reader=Actor.directConsumer("reader");
        var read=new NativeListOffset("reader",0,-1,5,1000);
        assertDoesNotThrow(()->PlanBuilder.legacy("t",List.of(reader),List.of(new OpenDirectConsumer("reader",List.of(new DirectPartition(0,0)),ResetPolicy.EARLIEST,0),read,new Close("reader"))));
        assertThrows(IllegalArgumentException.class,()->PlanBuilder.legacy("t",List.of(WRITER),List.of(new Open("writer"),new NativeListOffset("writer",0,-1,5,1000),new Close("writer"))));
    }
    @Test void nativeProducerProfilesAndCrossTopicActionsAreValidated() {
        var profile=new ProducerProfile(4000,2000,2000,1000);
        var actor=Actor.profiledProducer("writer",profile);
        var rec=new ActorWorkload.Record(new Fixed(0),"v");
        assertThrows(IllegalArgumentException.class,()->new ProducerProfile(4000,0,2000,1000));
        assertThrows(IllegalArgumentException.class,()->PlanBuilder.legacy("t",List.of(WRITER),List.of(new Open("writer"),new ProduceAttempt("writer",rec,AttemptOutcome.CLIENT_FAILURE,java.util.Set.of(),30000,0),new Close("writer"))));
        var plan=PlanBuilder.legacy("t",List.of(actor),List.of(new Open("writer"),new ProduceAttempt("writer",rec,AttemptOutcome.SUCCESS,java.util.Set.of(),10000,0,"other"),new Close("writer")));
        assertTrue(plan.requiresNativeProducer());
        assertThrows(IllegalArgumentException.class,()->plan.validateTopics(List.of(new studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec("t",1))));
        assertDoesNotThrow(()->plan.validateTopics(List.of(new studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec("t",1),new studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec("other",1))));
    }
    @Test void exactWireOperationsRequireAnOpenedMatchingRoute() {
        var raw=Actor.wire("raw"); var send=new WireProduce("raw",0,7,"x",20,1000);
        assertThrows(IllegalArgumentException.class,()->PlanBuilder.legacy("t",List.of(raw),List.of(new Open("raw"),send,new Close("raw"))));
        assertThrows(IllegalArgumentException.class,()->PlanBuilder.legacy("t",List.of(raw),List.of(new Open("raw"),new WireConnect("raw",1,1000),send,new Close("raw"))));
        assertThrows(IllegalArgumentException.class,()->new WireProduce("raw",0,9,"x",20,1000));
        assertDoesNotThrow(()->PlanBuilder.legacy("t",List.of(raw),List.of(new Open("raw"),new WireConnect("raw",0,1000),send,new Close("raw"))));
    }
    @Test void transactionalActorLifecycleIsChecked() {
        var writer=Actor.transactionalProducer("writer","id");
        var record=new Produce("writer",List.of(new ActorWorkload.Record(new Fixed(0),"v")));
        assertThrows(IllegalArgumentException.class,()->PlanBuilder.legacy("t",List.of(writer),List.of(new Open("writer"),record,new Close("writer"))));
        assertThrows(IllegalArgumentException.class,()->PlanBuilder.legacy("t",List.of(writer),List.of(new Open("writer"),new BeginTransaction("writer"),new Close("writer"))));
        assertThrows(IllegalArgumentException.class,()->PlanBuilder.legacy("t",List.of(writer),List.of(new Open("writer"),new EndTransaction("writer",true,1000,0),new Close("writer"))));
        assertThrows(IllegalArgumentException.class,()->PlanBuilder.legacy("t",List.of(writer),List.of(new Open("writer"),new BeginTransaction("writer"),new BeginTransaction("writer"),new Close("writer"))));
    }
    @Test void commitRefusalCanOnlyBeResolvedByAbortOrAbandonment() {
        var writer=Actor.transactionalProducer("writer","txn");
        var prefix=List.<Action>of(new Open("writer"),new BeginTransaction("writer"),new FailedCommit("writer",1000,java.util.OptionalInt.of(120)));
        for(Action forbidden:List.<Action>of(new EndTransaction("writer",true,1000,0),new BeginTransaction("writer"),new Close("writer"),new Produce("writer",List.of(new ActorWorkload.Record(new Fixed(0),"x"))))) {
            var actions=new java.util.ArrayList<>(prefix); actions.add(forbidden); actions.add(new Close("writer"));
            assertThrows(IllegalArgumentException.class,()->PlanBuilder.legacy("t",List.of(writer),actions));
        }
        var actions=new java.util.ArrayList<>(prefix);
        actions.addAll(List.of(new EndTransaction("writer",false,1000,0),new BeginTransaction("writer"),new ProduceAttempt("writer",new ActorWorkload.Record(new Fixed(0),"x"),AttemptOutcome.SUCCESS,java.util.Set.of(),1000,0,"other"),new EndTransaction("writer",true,1000,0),new Close("writer")));
        var plan=PlanBuilder.legacy("t",List.of(writer),actions);
        assertTrue(plan.requiresTransactionRecovery());
        assertThrows(IllegalArgumentException.class,()->plan.validateTopics(List.of(new studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec("t",1))));
        assertDoesNotThrow(()->plan.validateTopics(List.of(new studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec("t",1),new studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec("other",1))));
        assertThrows(IllegalArgumentException.class,()->new FailedCommit("writer",1000,java.util.OptionalInt.of(0)));
        assertThrows(IllegalArgumentException.class,()->new FailedCommit("writer",1000,java.util.OptionalInt.of(32768)));
    }
    @Test void outstandingProducerCannotCloseOrBeForgotten() {
        assertThrows(IllegalArgumentException.class,()->PlanBuilder.legacy("t",List.of(WRITER),List.of(new Open("writer"),QUEUE,new Close("writer"))));
        assertThrows(IllegalArgumentException.class,()->PlanBuilder.legacy("t",List.of(WRITER),List.of(new Open("writer"),new AwaitAcks("writer",1000),new Close("writer"))));
    }
    @Test void actorKindsAndBoundPartitionsAreChecked() {
        assertThrows(IllegalArgumentException.class,()->PlanBuilder.legacy("t",List.of(MEMBER),List.of(new Open("member"),new Metadata("member"),new Close("member"))));
        assertThrows(IllegalArgumentException.class,()->PlanBuilder.legacy("t",List.of(WRITER),List.of(new Open("writer"),new Produce("writer",List.of(new ActorWorkload.Record(new Bound("missing"),"v"))),new Close("writer"))));
        assertThrows(IllegalArgumentException.class,()->new AwaitAssignment(List.of(new Assignment("member",1)),List.of(0,1),1000));
    }
    @Test void checkpointDoesNotTurnAnActiveConsumerIntoAQuiescentWorkload() {
        var plan=PlanBuilder.legacy("t",List.of(MEMBER),List.of(new Open("member"),new Checkpoint("ready"),new Close("member")));
        var mutation=new Step.Mutate(new studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.MoveLeader(new studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition("t",0),new studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId(1)));
        assertThrows(IllegalArgumentException.class,()->plan.validateAgainst(List.of(new Step.StartWorkload(),new Step.AwaitWorkloadCheckpoint("ready"),mutation,new Step.ResumeWorkload("ready"),new Step.AwaitWorkload()),1));
    }
    @Test void exactPartitionReadsAndCompressionAreExplicitAndBounded() {
        var raw=Actor.wire("raw");
        var read=new WirePartitionRead("raw",0,PartitionReadOperation.FETCH,12,7,74,1000);
        assertThrows(IllegalArgumentException.class,()->new WirePartitionRead("raw",0,PartitionReadOperation.FETCH,13,7,74,1000));
        assertThrows(IllegalArgumentException.class,()->new WirePartitionRead("raw",0,PartitionReadOperation.LIST_OFFSETS,8,7,75,1000));
        assertThrows(IllegalArgumentException.class,()->PlanBuilder.legacy("t",List.of(raw),List.of(new Open("raw"),read,new Close("raw"))));
        assertDoesNotThrow(()->PlanBuilder.legacy("t",List.of(raw),List.of(new Open("raw"),new WireConnect("raw",0,1000),read,new Close("raw"))));
        assertThrows(IllegalArgumentException.class,()->new Actor("w",Role.WIRE,"",false,0,"","",1));
        assertThrows(IllegalArgumentException.class,()->new Actor("w",Role.IDEMPOTENT_PRODUCER,"",false,1,"","",5));
    }
    @Test void liveArmingRequiresAnExplicitScopedFutureBoundary() {
        var plan=PlanBuilder.legacy("t",List.of(MEMBER),List.of(new Open("member"),new Checkpoint("ready"),new Close("member")));
        var fault=LiveGroupCatalogue.instantiate(LiveGroupCatalogue.REBALANCE,"1",java.util.Map.of()).scenario().steps().stream().filter(Step.Inject.class::isInstance).map(Step.Inject.class::cast).findFirst().orElseThrow();
        assertThrows(IllegalArgumentException.class,()->plan.validateAgainst(List.of(new Step.StartWorkload(),new Step.AwaitWorkloadCheckpoint("ready"),fault,new Step.ResumeWorkload("ready"),new Step.AwaitWorkload()),1));
        assertDoesNotThrow(()->plan.validateAgainst(List.of(new Step.StartWorkload(),new Step.AwaitWorkloadCheckpoint("ready",Step.CheckpointMode.LIVE_CONTROL_LANE),fault,new Step.ResumeWorkload("ready"),new Step.AwaitWorkload()),1));
        var wait=new Step.AwaitFaultApplied(fault.rule().id(),java.time.Duration.ofSeconds(30));
        assertTrue(Steps.problem(List.of(new Step.StartWorkload(),new Step.AwaitWorkloadCheckpoint("ready",Step.CheckpointMode.LIVE_CONTROL_LANE),fault,wait,new Step.ResumeWorkload("ready"),new Step.AwaitWorkload())).isEmpty());
        assertTrue(Steps.problem(List.of(new Step.StartWorkload(),wait,new Step.AwaitWorkload())).isPresent());
        assertTrue(Steps.problem(List.of(new Step.StartWorkload(),new Step.AwaitWorkloadCheckpoint("ready"),fault,wait,new Step.ResumeWorkload("ready"),new Step.AwaitWorkload())).isPresent());
        assertThrows(IllegalArgumentException.class,()->new Step.AwaitFaultApplied(fault.rule().id(),java.time.Duration.ZERO));
    }
    @Test void directConsumerContractRejectsWrongLifecycleAndPositions() {
        var reader=Actor.directConsumer("reader");
        var open=new OpenDirectConsumer("reader",List.of(new DirectPartition(0,0)),ResetPolicy.NONE,1);
        var poll=new PollRecords("reader",List.of(new OffsetValue(0,6,"a"),new OffsetValue(0,9,"b")),0,1000);
        assertDoesNotThrow(()->PlanBuilder.legacy("t",List.of(reader),List.of(open,poll,new Close("reader"))));
        assertThrows(IllegalArgumentException.class,()->PlanBuilder.legacy("t",List.of(reader),List.of(new Open("reader"),new Close("reader"))));
        assertThrows(IllegalArgumentException.class,()->PlanBuilder.legacy("t",List.of(reader),List.of(poll,open,new Close("reader"))));
        assertThrows(IllegalArgumentException.class,()->PlanBuilder.legacy("t",List.of(reader),List.of(open,new PollRecords("reader",List.of(new OffsetValue(1,0,"v")),0,1000),new Close("reader"))));
        assertThrows(IllegalArgumentException.class,()->new DirectPartition(0,-3));
        assertThrows(IllegalArgumentException.class,()->new OpenDirectConsumer("reader",List.of(new DirectPartition(0,0),new DirectPartition(0,1)),ResetPolicy.NONE,0));
        assertThrows(IllegalArgumentException.class,()->new PollRecords("reader",List.of(),0,1000));
        assertThrows(IllegalArgumentException.class,()->new PollRecords("reader",List.of(new OffsetValue(0,0,"v")),1,1000));
        assertThrows(IllegalArgumentException.class,()->new PollRecords("reader",List.of(new OffsetValue(0,2,"a"),new OffsetValue(0,2,"b")),0,1000));
        assertThrows(IllegalArgumentException.class,()->new WireListOffset("wire",0,8,-2,0,1000));
    }
    @Test void nativePollWorkersRequireExclusiveOwnershipAndJoinBeforeClose() {
        var reader=Actor.subscribedConsumer("reader");
        var open=new Open("reader"); var start=new StartPollWindow("reader",1000); var join=new JoinPollWindow("reader"); var close=new Close("reader");
        assertDoesNotThrow(()->PlanBuilder.legacy("t",List.of(reader),List.of(open,start,join,close)));
        assertThrows(IllegalArgumentException.class,()->PlanBuilder.legacy("t",List.of(reader),List.of(open,start,close)));
        assertThrows(IllegalArgumentException.class,()->PlanBuilder.legacy("t",List.of(reader),List.of(open,join,close)));
        assertThrows(IllegalArgumentException.class,()->PlanBuilder.legacy("t",List.of(reader),List.of(open,start,start,join,close)));
        assertThrows(IllegalArgumentException.class,()->PlanBuilder.legacy("t",List.of(reader),List.of(open,start,new PollNative("reader",PollMode.NONEMPTY,"",false,1000),join,close)));
        assertThrows(IllegalArgumentException.class,()->PlanBuilder.legacy("t",List.of(reader),List.of(open,new CommitConsumed("reader",1000),close)));
        assertThrows(IllegalArgumentException.class,()->new PollNative("reader",PollMode.ONE_CALL,"",false,1000));
        assertDoesNotThrow(()->PlanBuilder.legacy("t",List.of(MEMBER),List.of(new Open("member"),new CommitConsumed("member",1000),new Close("member"))));
    }

    @Test void selectedCommitRequiresPreviouslyConsumedRecordAndNativeGroupProfile() {
        var group=Actor.manualGroupConsumer("g","group");
        var poll=new PollRecords("g",List.of(new OffsetValue(0,3,"r3")),0,1000,true);
        assertThrows(IllegalArgumentException.class,()->PlanBuilder.legacy("t",List.of(group),List.of(new Open("g"),new Close("g"))));
        assertThrows(IllegalArgumentException.class,()->PlanBuilder.legacy("t",List.of(group),List.of(new OpenGroupConsumer("g",ResetPolicy.EARLIEST),poll,new CommitRecord("g",0,4,1000),new Close("g"))));
        assertDoesNotThrow(()->PlanBuilder.legacy("t",List.of(group),List.of(new OpenGroupConsumer("g",ResetPolicy.EARLIEST),poll,new CommitRecord("g",0,3,1000),new Close("g"))));
    }

}
