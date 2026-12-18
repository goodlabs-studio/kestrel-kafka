// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package studio.goodlabs.kafka.kestrel.domain.scenario;

import studio.goodlabs.kafka.kestrel.domain.assertion.ActionAnswerOracle;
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
            e.actorWorkload().orElseThrow().validateTopics(e.scenario().cluster().topics());
            e.actorWorkload().orElseThrow().validateAgainst(e.scenario().steps(),e.actorWorkload().orElseThrow().partitionCount(e.scenario().cluster().topics()));
        }
    }
    @Test void recordKeysAndDirectOffsetsAreFirstClassActorContracts() {
        var absent=new ActorWorkload.Record(new Fixed(0),"v");
        var empty=new ActorWorkload.Record(new Fixed(0),"v","");
        assertNotEquals(absent,empty);
        assertTrue(new PlanBuilder().operations(List.of(new Open("writer"),new Produce("writer",List.of(empty)),new Close("writer"))).build("t",List.of(WRITER)).requiresKeyedRecords());
        var reader=Actor.directConsumer("reader");
        var read=new NativeListOffset("reader",0,-1,1000);
        assertDoesNotThrow(()->new PlanBuilder().operations(List.of(new OpenDirectConsumer("reader",List.of(new DirectPartition(0,0)),ResetPolicy.EARLIEST,0),read,new Close("reader"))).build("t",List.of(reader)));
        assertThrows(IllegalArgumentException.class,()->new PlanBuilder().operations(List.of(new Open("writer"),new NativeListOffset("writer",0,-1,1000),new Close("writer"))).build("t",List.of(WRITER)));
    }
    @Test void nativeProducerProfilesAndCrossTopicActionsAreValidated() {
        var profile=new ProducerProfile(4000,2000,2000,1000);
        var actor=Actor.profiledProducer("writer",profile);
        var rec=new ActorWorkload.Record(new Fixed(0),"v");
        assertThrows(IllegalArgumentException.class,()->new ProducerProfile(4000,0,2000,1000));
        var plan=new PlanBuilder().operations(List.of(new Open("writer"),new ProduceAttempt("writer",rec,10000,0,"other"),new Close("writer"))).build("t",List.of(actor));
        assertTrue(plan.requiresNativeProducer());
        assertThrows(IllegalArgumentException.class,()->plan.validateTopics(List.of(new studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec("t",1))));
        assertDoesNotThrow(()->plan.validateTopics(List.of(new studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec("t",1),new studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec("other",1))));
    }
    @Test void exactWireOperationsRequireAnOpenedMatchingRoute() {
        var raw=Actor.wire("raw"); var send=new WireProduce("raw",0,7,"x",1000);
        assertThrows(IllegalArgumentException.class,()->new PlanBuilder().operations(List.of(new Open("raw"),send,new Close("raw"))).build("t",List.of(raw)));
        assertThrows(IllegalArgumentException.class,()->new PlanBuilder().operations(List.of(new Open("raw"),new WireConnect("raw",1,1000),send,new Close("raw"))).build("t",List.of(raw)));
        // which Produce versions exist is the target's to state at preflight (ExactWireVersions), not a constructor's
        assertDoesNotThrow(()->new WireProduce("raw",0,9,"x",1000));
        assertDoesNotThrow(()->new PlanBuilder().operations(List.of(new Open("raw"),new WireConnect("raw",0,1000),send,new Close("raw"))).build("t",List.of(raw)));
    }
    @Test void transactionalActorLifecycleIsChecked() {
        var writer=Actor.transactionalProducer("writer","id");
        var record=new Produce("writer",List.of(new ActorWorkload.Record(new Fixed(0),"v")));
        assertThrows(IllegalArgumentException.class,()->new PlanBuilder().operations(List.of(new Open("writer"),record,new Close("writer"))).build("t",List.of(writer)));
        assertThrows(IllegalArgumentException.class,()->new PlanBuilder().operations(List.of(new Open("writer"),new BeginTransaction("writer"),new Close("writer"))).build("t",List.of(writer)));
        assertThrows(IllegalArgumentException.class,()->new PlanBuilder().operations(List.of(new Open("writer"),new EndTransaction("writer",true,1000,0),new Close("writer"))).build("t",List.of(writer)));
        assertThrows(IllegalArgumentException.class,()->new PlanBuilder().operations(List.of(new Open("writer"),new BeginTransaction("writer"),new BeginTransaction("writer"),new Close("writer"))).build("t",List.of(writer)));
    }
    @Test void commitRefusalCanOnlyBeResolvedByAbortOrAbandonment() {
        var writer=Actor.transactionalProducer("writer","txn");
        var prefix=List.<Action>of(new Open("writer"),new BeginTransaction("writer"),new CommitAttempt("writer",1000));
        for(Action forbidden:List.<Action>of(new EndTransaction("writer",true,1000,0),new BeginTransaction("writer"),new Close("writer"),new Produce("writer",List.of(new ActorWorkload.Record(new Fixed(0),"x"))))) {
            var actions=new java.util.ArrayList<>(prefix); actions.add(forbidden); actions.add(new Close("writer"));
            assertThrows(IllegalArgumentException.class,()->new PlanBuilder().operations(actions).build("t",List.of(writer)));
        }
        var actions=new java.util.ArrayList<>(prefix);
        actions.addAll(List.of(new EndTransaction("writer",false,1000,0),new BeginTransaction("writer"),new ProduceAttempt("writer",new ActorWorkload.Record(new Fixed(0),"x"),1000,0,"other"),new EndTransaction("writer",true,1000,0),new Close("writer")));
        var plan=new PlanBuilder().operations(actions).build("t",List.of(writer));
        assertTrue(plan.requiresTransactionRecovery());
        assertThrows(IllegalArgumentException.class,()->plan.validateTopics(List.of(new studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec("t",1))));
        assertDoesNotThrow(()->plan.validateTopics(List.of(new studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec("t",1),new studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec("other",1))));
    }
    @Test void outstandingProducerCannotCloseOrBeForgotten() {
        assertThrows(IllegalArgumentException.class,()->new PlanBuilder().operations(List.of(new Open("writer"),QUEUE,new Close("writer"))).build("t",List.of(WRITER)));
        assertThrows(IllegalArgumentException.class,()->new PlanBuilder().operations(List.of(new Open("writer"),new AwaitAcks("writer",1000),new Close("writer"))).build("t",List.of(WRITER)));
    }
    @Test void actorKindsAndBoundPartitionsAreChecked() {
        assertThrows(IllegalArgumentException.class,()->new PlanBuilder().operations(List.of(new Open("member"),new Metadata("member"),new Close("member"))).build("t",List.of(MEMBER)));
        assertThrows(IllegalArgumentException.class,()->new PlanBuilder().operations(List.of(new Open("writer"),new Produce("writer",List.of(new ActorWorkload.Record(new Bound("missing"),"v"))),new Close("writer"))).build("t",List.of(WRITER)));
        assertThrows(IllegalArgumentException.class,()->new AwaitAssignment(List.of("member","member"),2,1000));
        assertThrows(IllegalArgumentException.class,()->new AwaitAssignment(List.of("member","other"),1,1000),"two members cannot hold fewer partitions than there are members");
    }
    @Test void checkpointDoesNotTurnAnActiveConsumerIntoAQuiescentWorkload() {
        var plan=new PlanBuilder().operations(List.of(new Open("member"),new Checkpoint("ready"),new Close("member"))).build("t",List.of(MEMBER));
        var mutation=new Step.Mutate(new studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.MoveLeader(new studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition("t",0),new studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId(1)));
        assertThrows(IllegalArgumentException.class,()->plan.validateAgainst(List.of(new Step.StartWorkload(),new Step.AwaitWorkloadCheckpoint("ready"),mutation,new Step.ResumeWorkload("ready"),new Step.AwaitWorkload()),1));
    }
    @Test void exactPartitionReadsAndCompressionAreExplicitAndBounded() {
        var raw=Actor.wire("raw");
        var read=new WirePartitionRead("raw",0,PartitionReadOperation.FETCH,12,7,1000);
        assertThrows(IllegalArgumentException.class,()->new WirePartitionRead("raw",0,PartitionReadOperation.FETCH,13,7,1000));
        assertThrows(IllegalArgumentException.class,()->new PlanBuilder().operations(List.of(new Open("raw"),read,new Close("raw"))).build("t",List.of(raw)));
        assertDoesNotThrow(()->new PlanBuilder().operations(List.of(new Open("raw"),new WireConnect("raw",0,1000),read,new Close("raw"))).build("t",List.of(raw)));
        assertThrows(IllegalArgumentException.class,()->new Actor("w",Role.WIRE,"",false,0,"","",1));
        assertThrows(IllegalArgumentException.class,()->new Actor("w",Role.IDEMPOTENT_PRODUCER,"",false,1,"","",5));
    }
    @Test void liveArmingRequiresAnExplicitScopedFutureBoundary() {
        var plan=new PlanBuilder().operations(List.of(new Open("member"),new Checkpoint("ready"),new Close("member"))).build("t",List.of(MEMBER));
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
        var poll=new PollRecords("reader",2,1000);
        assertDoesNotThrow(()->new PlanBuilder().operations(List.of(open,poll,new Close("reader"))).build("t",List.of(reader)));
        assertThrows(IllegalArgumentException.class,()->new PlanBuilder().operations(List.of(new Open("reader"),new Close("reader"))).build("t",List.of(reader)));
        assertThrows(IllegalArgumentException.class,()->new PlanBuilder().operations(List.of(poll,open,new Close("reader"))).build("t",List.of(reader)));
        assertThrows(IllegalArgumentException.class,()->new DirectPartition(0,-3));
        assertThrows(IllegalArgumentException.class,()->new OpenDirectConsumer("reader",List.of(new DirectPartition(0,0),new DirectPartition(0,1)),ResetPolicy.NONE,0));
        assertThrows(IllegalArgumentException.class,()->new PollRecords("reader",0,1000),"a poll stops after records or at an error");
        assertThrows(IllegalArgumentException.class,()->new PollRecords("reader",2,true,true,1000),"not both");
        assertThrows(IllegalArgumentException.class,()->new PollRecords("reader",0,true,false,1000),"an error is observed only when tolerated");
        assertThrows(IllegalArgumentException.class,()->new ActionAnswerOracle.Exact(List.of(Expect.at(0,2,"a"),Expect.at(0,2,"b"))),"offsets increase per partition (the statement, not the request)");
    }
    @Test void nativePollWorkersRequireExclusiveOwnershipAndJoinBeforeClose() {
        var reader=Actor.subscribedConsumer("reader");
        var open=new Open("reader"); var start=new StartPollWindow("reader",1000); var join=new JoinPollWindow("reader"); var close=new Close("reader");
        assertDoesNotThrow(()->new PlanBuilder().operations(List.of(open,start,join,close)).build("t",List.of(reader)));
        assertThrows(IllegalArgumentException.class,()->new PlanBuilder().operations(List.of(open,start,close)).build("t",List.of(reader)));
        assertThrows(IllegalArgumentException.class,()->new PlanBuilder().operations(List.of(open,join,close)).build("t",List.of(reader)));
        assertThrows(IllegalArgumentException.class,()->new PlanBuilder().operations(List.of(open,start,start,join,close)).build("t",List.of(reader)));
        assertThrows(IllegalArgumentException.class,()->new PlanBuilder().operations(List.of(open,start,new PollNative("reader",PollMode.NONEMPTY,"",false,1000),join,close)).build("t",List.of(reader)));
        assertThrows(IllegalArgumentException.class,()->new PlanBuilder().operations(List.of(open,new CommitConsumed("reader",1000),close)).build("t",List.of(reader)));
        assertThrows(IllegalArgumentException.class,()->new PollNative("reader",PollMode.ONE_CALL,"",false,1000));
        assertDoesNotThrow(()->new PlanBuilder().operations(List.of(new Open("member"),new CommitConsumed("member",1000),new Close("member"))).build("t",List.of(MEMBER)));
    }

    @Test void selectedCommitRequiresPreviouslyConsumedRecordAndNativeGroupProfile() {
        var group=Actor.manualGroupConsumer("g","group");
        var poll=new PollRecords("g",1,1000);
        assertThrows(IllegalArgumentException.class,()->new PlanBuilder().operations(List.of(new Open("g"),new Close("g"))).build("t",List.of(group)));
        assertThrows(IllegalArgumentException.class,()->new PlanBuilder().operations(List.of(new OpenGroupConsumer("g",ResetPolicy.EARLIEST),new CommitRecord("g",0,3,1000),new Close("g"))).build("t",List.of(group)),"a record is committed after its consumer polled");
        assertDoesNotThrow(()->new PlanBuilder().operations(List.of(new OpenGroupConsumer("g",ResetPolicy.EARLIEST),poll,new CommitRecord("g",0,3,1000),new Close("g"))).build("t",List.of(group)));
    }

}
