// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package studio.goodlabs.kafka.kestrel.host.internal;

import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;
import static org.junit.jupiter.api.Assertions.*;
import static studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.*;

class ActorReportsTest {
    @Test void conditionalResolutionRequiresActualBranchAndSettlement(){
        var w=ActorWorkload.newBuilder().setTopic("t").addActions(ActorAction.newBuilder().setId("#1").setResolveTransaction(ActorResolveTransaction.newBuilder().setActor("writer").setCommitMillis(1000).setRetryCommit(false).setAbortMillis(1000))).addActions(ActorAction.newBuilder().setId("#2").setSettleTransaction(ActorSettleTransaction.newBuilder().setActor("writer").setPrior(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#1")))).addActions(ActorAction.newBuilder().setId("#3").setRecoverTransaction(ActorRecoverTransaction.newBuilder().setActor("replacement").setPriorActor("writer").setPrior(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#1")).setOutput("output").setTimeoutMillis(1000))).build();
        var resolved=ActorTransactionResolutionObservation.newBuilder().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#1")).setProduced(false).setCommitAttempted(true).setCommitted(true).setAbortAttempted(false).build();
        var recovered=ActorTransactionRecoveryObservation.newBuilder().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#3")).setPrior(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#1")).setSkipped(true).setCommitted(false).build();
        var a=ActorObservation.newBuilder().setActor("writer").addTransactionResolutions(resolved).build();var b=ActorObservation.newBuilder().setActor("replacement").addTransactionRecoveries(recovered).build();var report=ActorCompletionReport.newBuilder().addActors(a).addActors(b).build();
        assertDoesNotThrow(()->TransactionResolutionReports.validate(w,report));
        var projected=TransactionResolutionReports.domain(report).orElseThrow();
        assertEquals(studio.goodlabs.kafka.kestrel.domain.identity.ActionId.generated(1),projected.recoveries().get(0).prior());
        assertTrue(projected.recoveries().get(0).skipped());
        assertThrows(RuntimeException.class,()->TransactionResolutionReports.validate(w,report.toBuilder().setActors(0,a.toBuilder().clearTransactionResolutions()).build()));
        assertThrows(RuntimeException.class,()->TransactionResolutionReports.validate(w,report.toBuilder().setActors(0,a.toBuilder().setTransactionResolutions(0,resolved.toBuilder().clearCommitted())).build()));
        assertThrows(RuntimeException.class,()->TransactionResolutionReports.validate(w,report.toBuilder().setActors(1,b.toBuilder().setTransactionRecoveries(0,recovered.toBuilder().setSkipped(false).setCommitted(true))).build()));
        var failed=resolved.toBuilder().setCommitted(false).setCommitError("refused").setAbortAttempted(true).build();var retry=recovered.toBuilder().setSkipped(false).setCommitted(true).setConsumed("input").build();var failure=report.toBuilder().setActors(0,a.toBuilder().setTransactionResolutions(0,failed)).setActors(1,b.toBuilder().setTransactionRecoveries(0,retry)).build();assertDoesNotThrow(()->TransactionResolutionReports.validate(w,failure));
        // a recovery reports the record it consumed: whether it is the input the request names is the definition's judgment (processed_input), so another record is an honest observation, admitted
        // (and then FAILED); a reprocessing recovery that reports no record is an omitted observation
        assertDoesNotThrow(()->TransactionResolutionReports.validate(w,failure.toBuilder().setActors(1,b.toBuilder().setTransactionRecoveries(0,retry.toBuilder().setConsumed("other"))).build()));
        assertThrows(RuntimeException.class,()->TransactionResolutionReports.validate(w,failure.toBuilder().setActors(1,b.toBuilder().setTransactionRecoveries(0,retry.toBuilder().clearConsumed())).build()));
        // an empty value and a whitespace-only value are observations (present), never an omitted one
        assertDoesNotThrow(()->TransactionResolutionReports.validate(w,failure.toBuilder().setActors(1,b.toBuilder().setTransactionRecoveries(0,retry.toBuilder().setConsumed(""))).build()));
        assertDoesNotThrow(()->TransactionResolutionReports.validate(w,failure.toBuilder().setActors(1,b.toBuilder().setTransactionRecoveries(0,retry.toBuilder().setConsumed("  "))).build()));
        // what the observation must show is the definition's statement (S21), so an honest observation of another outcome is admitted
        assertDoesNotThrow(()->TransactionResolutionReports.validate(w,failure.toBuilder().setActors(0,a.toBuilder().setTransactionResolutions(0,failed.toBuilder().setAbortError("failed"))).build()));
    }
    @Test void fireAndForgetCannotHaveAnAcknowledgmentReceipt(){
        var w=ActorWorkload.newBuilder().setTopic("t").addActions(ActorAction.newBuilder().setId("#1").setWireAcksProduce(ActorWireAcksProduce.newBuilder().setActor("wire").setVersion(7).setAcks(0).setTimeoutMillis(1000))).build();
        var r=ActorWireAcksObservation.newBuilder().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#1")).setSent(true).build();var a=ActorObservation.newBuilder().setActor("wire").addWireAcks(r).build();
        assertDoesNotThrow(()->WireAcksReports.validate(w,a));assertDoesNotThrow(()->WireAcksReports.validate(w,a.toBuilder().setWireAcks(0,r.toBuilder().setErrorCode(0)).build()));assertThrows(RuntimeException.class,()->WireAcksReports.validate(w,a.toBuilder().clearWireAcks().build()));assertThrows(RuntimeException.class,()->WireAcksReports.validate(w,a.toBuilder().setWireAcks(0,r.toBuilder().clearSent()).build()));
    }
    @Test void socketResetReceiptsRequirePendingPollActualResetAndJoin(){
        var w=ActorWorkload.newBuilder().setTopic("t").addActions(ActorAction.newBuilder().setId("#1").setResetAbandonablePoll(ActorWait.newBuilder().setActor("reader").setTimeoutMillis(15000))).build();
        var r=ActorResetPollObservation.newBuilder().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#1")).setSocketsReset(1).setPollPending(true).setJoined(true).build();
        var obs=ActorObservation.newBuilder().setActor("reader").addResetPolls(r).build();
        assertDoesNotThrow(()->NativeConsumerReports.validate(w,obs));
        assertThrows(RuntimeException.class,()->NativeConsumerReports.validate(w,obs.toBuilder().clearResetPolls().build()));
        assertThrows(RuntimeException.class,()->NativeConsumerReports.validate(w,obs.toBuilder().addResetPolls(r).build()));
        assertThrows(RuntimeException.class,()->NativeConsumerReports.validate(w,obs.toBuilder().setResetPolls(0,r.toBuilder().setSocketsReset(0)).build()));
        assertThrows(RuntimeException.class,()->NativeConsumerReports.validate(w,obs.toBuilder().setResetPolls(0,r.toBuilder().setPollPending(false)).build()));
        assertThrows(RuntimeException.class,()->NativeConsumerReports.validate(w,obs.toBuilder().setResetPolls(0,r.toBuilder().setJoined(false)).build()));
    }
    @Test void batchProduceReceiptsMustAnswerExactlyTheDeclaredEntities(){
        var p=TopicPartitionRef.newBuilder().setTopic("t").setPartition(0).build();var q=p.toBuilder().setTopic("u").build();
        var w=ActorWorkload.newBuilder().setTopic("t").addActions(ActorAction.newBuilder().setId("#1").setWireBatchProduce(ActorWireBatchProduce.newBuilder().setActor("wire").setVersion(7).setAcks(-1).setTimeoutMillis(1000).addTargets(ProduceEntity.newBuilder().setPartition(p)).addTargets(ProduceEntity.newBuilder().setPartition(q)))).build();
        var r=ActorBatchProduceObservation.newBuilder().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#1")).addEntities(ProduceEntityObservation.newBuilder().setPartition(p).setErrorCode(0)).addEntities(ProduceEntityObservation.newBuilder().setPartition(q).setErrorCode(6)).build();
        var obs=ActorObservation.newBuilder().setActor("wire").addBatchProduces(r).build();
        assertDoesNotThrow(()->BatchProduceReports.validate(w,obs));
        assertThrows(RuntimeException.class,()->BatchProduceReports.validate(w,obs.toBuilder().clearBatchProduces().build()));
        assertThrows(RuntimeException.class,()->BatchProduceReports.validate(w,obs.toBuilder().setBatchProduces(0,r.toBuilder().setEntities(1,r.getEntities(0))).build()));
        assertThrows(RuntimeException.class,()->BatchProduceReports.validate(w,obs.toBuilder().setBatchProduces(0,r.toBuilder().setEntities(1,r.getEntities(1).toBuilder().clearErrorCode())).build()));
    }
    @Test void nativeConsumerErrorReceiptsMustBeOrderedAndTyped(){
        var check=ActorCheckConsumerErrors.newBuilder().setActor("member").setUntilError(82).setUntilNonRetriable(true).setTimeoutMillis(1000);
        var w=ActorWorkload.newBuilder().setTopic("t").addActions(ActorAction.newBuilder().setId("#1").setCheckConsumerErrors(check)).build();
        var e=ActorConsumerError.newBuilder().setMessage("fenced").setKafkaCode(82).setRetriable(false).build();
        var receipt=ActorConsumerErrorObservation.newBuilder().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#1")).addErrors(e).build();
        var obs=ActorObservation.newBuilder().setActor("member").addConsumerErrors(receipt).build();
        assertDoesNotThrow(()->NativeConsumerReports.validate(w,obs));
        assertThrows(RuntimeException.class,()->NativeConsumerReports.validate(w,obs.toBuilder().clearConsumerErrors().build()));
        assertThrows(RuntimeException.class,()->NativeConsumerReports.validate(w,obs.toBuilder().setConsumerErrors(0,receipt.toBuilder().setErrors(0,e.toBuilder().clearRetriable())).build()));
        assertThrows(RuntimeException.class,()->NativeConsumerReports.validate(w,obs.toBuilder().addConsumerErrors(receipt).build()));
    }
    private static ActorWorkload workload() {
        return ActorWorkload.newBuilder().setTopic("orders").addActors(WorkloadActor.newBuilder().setId("wire").setRole(WorkloadActorRole.WORKLOAD_ACTOR_ROLE_WIRE))
                .addActions(ActorAction.newBuilder().setId("#1").setWireInitProducerId(ActorWireInitProducerId.newBuilder().setActor("wire").setVersion(5).setTimeoutMillis(1000))).build();
    }
    @Test void multiTopicPollReceiptsRejectMissingOrWrongTopicAndUnexpectedErrors(){
        var a=TopicOffsetValue.newBuilder().setTopic("a").setPartition(0).setOffset(0).setValue("a0").build();var b=a.toBuilder().setTopic("b").setValue("b0").build();
        var w=ActorWorkload.newBuilder().setTopic("a").addActions(ActorAction.newBuilder().setId("#1").setPollTopicRecords(ActorPollTopicRecords.newBuilder().setActor("reader").setTimeoutMillis(1000).setStopAfterRecords(2))).build();
        var receipt=ActorTopicPollObservation.newBuilder().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#1")).addRecords(b).addRecords(a).build();var obs=ActorObservation.newBuilder().setActor("reader").addTopicPolls(receipt).build();
        assertDoesNotThrow(()->NativeConsumerReports.validate(w,obs));
        assertThrows(RuntimeException.class,()->NativeConsumerReports.validate(w,obs.toBuilder().clearTopicPolls().build()));
        assertThrows(RuntimeException.class,()->NativeConsumerReports.validate(w,obs.toBuilder().addTopicPolls(receipt).build()));
        // which records a subscription poll returned is the definition's statement (ActionAnswerOracle.TopicDelivery): a record of another topic is admitted here for its shape
        assertDoesNotThrow(()->NativeConsumerReports.validate(w,obs.toBuilder().setTopicPolls(0,receipt.toBuilder().setRecords(0,b.toBuilder().setTopic("c"))).build()));
        assertThrows(RuntimeException.class,()->NativeConsumerReports.validate(w,obs.toBuilder().setTopicPolls(0,receipt.toBuilder().addErrors("unexpected")).build()));
        assertThrows(RuntimeException.class,()->NativeConsumerReports.validate(w,obs.toBuilder().setTopicPolls(0,receipt.toBuilder().setRecords(0,b.toBuilder().clearOffset())).build()));
    }
    @Test void epochLookupRequiresActualBoundEpochsAndIndependentDirectAnswer(){
        var w=ActorWorkload.newBuilder().setTopic("a").addActions(ActorAction.newBuilder().setId("#1").setCaptureLeaderEpoch(ActorCaptureLeaderEpoch.newBuilder().setTimeoutMillis(1000).setActor("wire"))).addActions(ActorAction.newBuilder().setId("#2").setCaptureLeaderEpoch(ActorCaptureLeaderEpoch.newBuilder().setTimeoutMillis(1000).setActor("wire").setPrior(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#1")).setIncrement(1))).addActions(ActorAction.newBuilder().setId("#3").setEpochEndOffset(ActorEpochEndOffset.newBuilder().setTimeoutMillis(1000).setActor("wire").setCurrent(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#2")).setRequested(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#1")))).build();
        var first=ActorLeaderEpochCapture.newBuilder().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#1")).setBroker(0).setEpoch(5).setTopic("a").setTopicId("0123456789abcdef0123456789abcdef").build();var second=first.toBuilder().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#2")).setEpoch(6).build();
        var result=EpochEndOffsetResult.newBuilder().setErrorCode(0).setEpoch(5).setEndOffset(3).build();var query=ActorEpochEndOffsetObservation.newBuilder().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#3")).setCurrentEpoch(6).setRequestedEpoch(5).setSelected(result).setDirect(result).build();var obs=ActorObservation.newBuilder().setActor("wire").addLeaderEpochs(first).addLeaderEpochs(second).addEpochEndOffsets(query).build();
        assertDoesNotThrow(()->LeaderEpochReports.validate(w,obs));
        var projected=LeaderEpochReports.domain(ActorCompletionReport.newBuilder().addActors(obs).build()).orElseThrow();
        assertEquals(6,projected.queries().get(0).currentEpoch());
        assertEquals(5,projected.queries().get(0).requestedEpoch());
        assertEquals(3L,projected.queries().get(0).selected().endOffset());
        assertEquals(projected.queries().get(0).selected(),projected.queries().get(0).direct());
        assertThrows(RuntimeException.class,()->LeaderEpochReports.validate(w,obs.toBuilder().clearLeaderEpochs().build()));
        assertThrows(RuntimeException.class,()->LeaderEpochReports.validate(w,obs.toBuilder().setLeaderEpochs(1,second.toBuilder().setEpoch(7)).build()));
        assertThrows(RuntimeException.class,()->LeaderEpochReports.validate(w,obs.toBuilder().setEpochEndOffsets(0,query.toBuilder().clearDirect()).build()));
        assertThrows(RuntimeException.class,()->LeaderEpochReports.validate(w,obs.toBuilder().setEpochEndOffsets(0,query.toBuilder().setRequestedEpoch(6)).build()));
    }

    @Test void discoveryReceiptsMustProveActualReadsAndOutstandingProduce(){
        var w=ActorWorkload.newBuilder().setTopic("future").addActions(ActorAction.newBuilder().setId("#1").setAwaitDiscovery(ActorAwaitDiscovery.newBuilder().setActor("writer").setRequirePendingProduce(true).setTimeoutMillis(1000))).build();
        var r=ActorDiscoveryObservation.newBuilder().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#1")).setMetadataReads(1).setPendingProduce(true).build();
        var obs=ActorObservation.newBuilder().setActor("writer").addDiscovery(r).build();
        assertDoesNotThrow(()->NativeConsumerReports.validate(w,obs));
        assertThrows(RuntimeException.class,()->NativeConsumerReports.validate(w,obs.toBuilder().clearDiscovery().build()));
        assertThrows(RuntimeException.class,()->NativeConsumerReports.validate(w,obs.toBuilder().addDiscovery(r).build()));
        assertThrows(RuntimeException.class,()->NativeConsumerReports.validate(w,obs.toBuilder().setDiscovery(0,r.toBuilder().setMetadataReads(0)).build()));
        assertThrows(RuntimeException.class,()->NativeConsumerReports.validate(w,obs.toBuilder().setDiscovery(0,r.toBuilder().setPendingProduce(false)).build()));
        assertThrows(RuntimeException.class,()->NativeConsumerReports.validate(w,obs.toBuilder().setDiscovery(0,r.toBuilder().clearPendingProduce()).build()));
    }

    @Test void batchOffsetReceiptsMustPreserveEveryOrderedGroupAndOffset(){
        var a=GroupOffsetResult.newBuilder().setGroup("a").setErrorCode(0).setOffset(10).build();
        var b=GroupOffsetResult.newBuilder().setGroup("b").setErrorCode(14).build();
        var action=ActorBatchOffsetFetch.newBuilder().setActor("reader").setPartition(0).setTimeoutMillis(1000).addGroupNames("a").addGroupNames("b");
        var w=ActorWorkload.newBuilder().setTopic("orders").addActions(ActorAction.newBuilder().setId("#1").setBatchOffsetFetch(action)).build();
        var result=ActorBatchOffsetObservation.newBuilder().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#1")).addGroups(a).addGroups(b).build();
        var obs=ActorObservation.newBuilder().setActor("reader").addBatchOffsets(result).build();
        assertDoesNotThrow(()->BatchOffsetReports.validate(w,obs));
        assertThrows(RuntimeException.class,()->BatchOffsetReports.validate(w,obs.toBuilder().clearBatchOffsets().build()));
        assertThrows(RuntimeException.class,()->BatchOffsetReports.validate(w,obs.toBuilder().addBatchOffsets(result).build()));
        // what a group answered is the assertion's to judge (#525, S21), so a different offset is admitted
        assertDoesNotThrow(()->BatchOffsetReports.validate(w,obs.toBuilder().setBatchOffsets(0,result.toBuilder().setGroups(0,a.toBuilder().setOffset(11))).build()));
        assertThrows(RuntimeException.class,()->BatchOffsetReports.validate(w,obs.toBuilder().setBatchOffsets(0,result.toBuilder().clearGroups().addGroups(b).addGroups(a)).build()));
        assertThrows(RuntimeException.class,()->BatchOffsetReports.validate(w,obs.toBuilder().setBatchOffsets(0,result.toBuilder().setGroups(1,b.toBuilder().setOffset(0))).build()));
        assertThrows(RuntimeException.class,()->BatchOffsetReports.validate(w,obs.toBuilder().setBatchOffsets(0,result.toBuilder().setGroups(1,b.toBuilder().clearErrorCode())).build()));
        assertThrows(RuntimeException.class,()->BatchOffsetReports.validate(w,obs.toBuilder().setActor("wrong").build()));
        var domain=BatchOffsetReports.domain(ActorCompletionReport.newBuilder().addActors(obs).build()).orElseThrow();
        assertEquals(10L,domain.receipt("reader",studio.goodlabs.kafka.kestrel.domain.identity.ActionRef.generated(1)).groups().get(0).offset().orElseThrow());
    }

    @Test void aGroupWithNoCommitIsAdmittedAsACleanAnswerWithNoOffsetAndStaysDistinctFromARefusal(){
        var none=GroupOffsetResult.newBuilder().setGroup("a").setErrorCode(0).build();
        var refused=GroupOffsetResult.newBuilder().setGroup("b").setErrorCode(14).build();
        var action=ActorBatchOffsetFetch.newBuilder().setActor("reader").setPartition(0).setTimeoutMillis(1000).addGroupNames("a").addGroupNames("b");
        var w=ActorWorkload.newBuilder().setTopic("orders").addActions(ActorAction.newBuilder().setId("#1").setBatchOffsetFetch(action)).build();
        var result=ActorBatchOffsetObservation.newBuilder().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#1")).addGroups(none).addGroups(refused).build();
        var obs=ActorObservation.newBuilder().setActor("reader").addBatchOffsets(result).build();
        assertDoesNotThrow(()->BatchOffsetReports.validate(w,obs));
        var groups=BatchOffsetReports.domain(ActorCompletionReport.newBuilder().addActors(obs).build()).orElseThrow()
            .receipt("reader",studio.goodlabs.kafka.kestrel.domain.identity.ActionRef.generated(1)).groups();
        assertTrue(groups.get(0).uncommitted());
        assertFalse(groups.get(1).uncommitted());
        assertEquals(14,groups.get(1).error());
        // a refusal that also carries an offset is still no answer a coordinator gives
        assertThrows(RuntimeException.class,()->BatchOffsetReports.validate(w,obs.toBuilder().setBatchOffsets(0,result.toBuilder().setGroups(1,refused.toBuilder().setOffset(0))).build()));
    }

    @Test void coordinatorReceiptsRequireExplicitKeysAndActualBoundRoute() {
        var w=ActorWorkload.newBuilder().setTopic("orders").addActors(WorkloadActor.newBuilder().setId("wire"))
            .addActions(ActorAction.newBuilder().setId("#1").setLookupCoordinator(ActorLookupCoordinator.newBuilder().setActor("wire").setKind(CoordinatorKind.COORDINATOR_KIND_TRANSACTION).setVersion(3).addKeyNames("txn").setTimeoutMillis(1000)))
            .addActions(ActorAction.newBuilder().setId("#2").setInitAtCoordinator(ActorInitAtCoordinator.newBuilder().setActor("wire").setLookup(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#1")).setKey("txn").setRoute(CoordinatorRoute.COORDINATOR_ROUTE_ADVERTISED).setTimeoutMillis(1000))).build();
        var key=CoordinatorKeyObservation.newBuilder().setKey("txn").setNode(1).setErrorCode(0).setEndpoint("localhost:9092");
        var lookup=ActorCoordinatorLookupObservation.newBuilder().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#1")).setKind(CoordinatorKind.COORDINATOR_KIND_TRANSACTION).setVersion(3).setAttempts(1).addKeys(key);
        var init=ActorCoordinatorInitObservation.newBuilder().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#2")).setLookup(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#1")).setKey("txn").setNode(1).setErrorCode(0).setEndpoint("localhost:9092");
        var obs=ActorObservation.newBuilder().setActor("wire").addCoordinatorLookups(lookup).addCoordinatorInits(init);
        assertDoesNotThrow(()->CoordinatorReports.validate(w,obs.build()));
        assertThrows(RuntimeException.class,()->CoordinatorReports.validate(w,obs.clone().clearCoordinatorLookups().build()));
        assertThrows(RuntimeException.class,()->CoordinatorReports.validate(w,obs.clone().setCoordinatorInits(0,init.clone().setNode(0)).build()));
        assertThrows(RuntimeException.class,()->CoordinatorReports.validate(w,obs.clone().setCoordinatorLookups(0,lookup.clone().setKeys(0,key.clone().clearErrorCode())).build()));
        assertThrows(RuntimeException.class,()->CoordinatorReports.validate(w,obs.clone().setCoordinatorLookups(0,lookup.clone().setAttempts(2).addPrecedingErrors(15)).build()));
        assertThrows(RuntimeException.class,()->CoordinatorReports.validate(w,obs.clone().addCoordinatorInits(init).build()));
    }

    @Test void groupBindingMustReferenceTheActualSuccessfulBatchEntry(){
        var w=ActorWorkload.newBuilder().setTopic("orders").addActors(WorkloadActor.newBuilder().setId("probe")).addActors(WorkloadActor.newBuilder().setId("member").setGroup("a"))
            .addActions(ActorAction.newBuilder().setId("#1").setLookupCoordinator(ActorLookupCoordinator.newBuilder().setActor("probe").setKind(CoordinatorKind.COORDINATOR_KIND_GROUP).setVersion(4).addKeyNames("a").setTimeoutMillis(1000)))
            .addActions(ActorAction.newBuilder().setId("#2").setBindGroupCoordinator(ActorBindGroupCoordinator.newBuilder().setActor("member").setLookupActor("probe").setLookup(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#1")).setTimeoutMillis(1000))).build();
        var key=CoordinatorKeyObservation.newBuilder().setKey("a").setNode(0).setErrorCode(0).setEndpoint("broker:9000");
        var lookup=ActorCoordinatorLookupObservation.newBuilder().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#1")).setKind(CoordinatorKind.COORDINATOR_KIND_GROUP).setVersion(4).setAttempts(1).addKeys(key);
        var binding=ActorGroupBindingObservation.newBuilder().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#2")).setLookupActor("probe").setLookup(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#1")).setGroup("a").setNode(0).setEndpoint("broker:9000");
        var member=ActorObservation.newBuilder().setActor("member").addGroupBindings(binding);
        var report=ActorCompletionReport.newBuilder().addActors(ActorObservation.newBuilder().setActor("probe").addCoordinatorLookups(lookup)).addActors(member);
        assertDoesNotThrow(()->CoordinatorReports.validateBindings(w,report.build()));
        assertThrows(RuntimeException.class,()->CoordinatorReports.validateBindings(w,report.clone().setActors(1,member.clone().clearGroupBindings()).build()));
        assertThrows(RuntimeException.class,()->CoordinatorReports.validateBindings(w,report.clone().setActors(1,member.clone().setGroupBindings(0,binding.clone().setEndpoint("wrong:9000"))).build()));
        assertThrows(RuntimeException.class,()->CoordinatorReports.validateBindings(w,report.clone().setActors(1,member.clone().addGroupBindings(binding)).build()));
        assertThrows(RuntimeException.class,()->CoordinatorReports.validateBindings(w,report.clone().setActors(1,member.clone().setGroupBindings(0,binding.clone().clearNode())).build()));
    }

    @Test void nativeIdentityRequiresTheDeclaredActionAndExplicitTuple() {
        var w=ActorWorkload.newBuilder().setTopic("orders").addActors(WorkloadActor.newBuilder().setId("writer"))
                .addActions(ActorAction.newBuilder().setId("#1").setObserveProducerIdentity(ActorWait.newBuilder().setActor("writer").setTimeoutMillis(1000))).build();
        var identity=NativeProducerIdentityObservation.newBuilder().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#1")).setProducerId(12).setProducerEpoch(0);
        var obs=ActorObservation.newBuilder().setActor("writer").addNativeProducerIdentities(identity);
        var report=ActorCompletionReport.newBuilder().addCompleted(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#1")).addActors(obs).build();
        assertDoesNotThrow(()->ActorReports.report(w,report));
        assertThrows(RuntimeException.class,()->ActorReports.report(w,report.toBuilder().setActors(0,obs.clone().clearNativeProducerIdentities()).build()));
        assertThrows(RuntimeException.class,()->ActorReports.report(w,report.toBuilder().setActors(0,obs.clone().setNativeProducerIdentities(0,identity.clone().clearProducerEpoch())).build()));
        assertThrows(RuntimeException.class,()->ActorReports.report(w,report.toBuilder().setActors(0,obs.clone().setNativeProducerIdentities(0,identity.clone().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#2")))).build()));
    }
    @Test void stagedAndStableOffsetsRequireCompleteTypedReceipts() {
        var w=ActorWorkload.newBuilder().setTopic("orders").addActors(WorkloadActor.newBuilder().setId("txn")).addActors(WorkloadActor.newBuilder().setId("group"))
                .addActions(ActorAction.newBuilder().setId("#1").setStageTransactionalOffset(ActorStageTransactionalOffset.newBuilder().setTransactionActor("txn").setGroupActor("group").setOffset(6).setTimeoutMillis(1000)))
                .addActions(ActorAction.newBuilder().setId("#2").setStableOffsetFetch(ActorStableOffsetFetch.newBuilder().setActor("group").setTimeoutMillis(1000)))
                .addActions(ActorAction.newBuilder().setId("#3").setStableOffsetFetch(ActorStableOffsetFetch.newBuilder().setActor("group").setRetryUnstable(true).setTimeoutMillis(1000))).build();
        var stage=ActorStagedOffsetObservation.newBuilder().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#1")).setGroupActor("group").setProducerId(12).setProducerEpoch(0).setAddOffsetsError(0).setTxnOffsetCommitError(0);
        var unstable=ActorStableOffsetObservation.newBuilder().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#2")).setTopError(0).setPartitionError(88).setAttempts(1);
        var stable=ActorStableOffsetObservation.newBuilder().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#3")).setTopError(0).setPartitionError(0).setAttempts(2).setOffset(6);
        var txn=ActorObservation.newBuilder().setActor("txn").addStagedOffsets(stage);
        var group=ActorObservation.newBuilder().setActor("group").addStableOffsets(unstable).addStableOffsets(stable);
        var report=ActorCompletionReport.newBuilder().addCompleted(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#1")).addCompleted(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#2")).addCompleted(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#3")).addActors(txn).addActors(group).build();
        assertDoesNotThrow(()->ActorReports.report(w,report));
        assertThrows(RuntimeException.class,()->ActorReports.report(w,report.toBuilder().setActors(0,txn.clone().setStagedOffsets(0,stage.clone().clearTxnOffsetCommitError())).build()));
        assertThrows(RuntimeException.class,()->ActorReports.report(w,report.toBuilder().setActors(1,group.clone().setStableOffsets(0,unstable.clone().setPartitionError(0))).build()));
        // what the observation must show is the definition's statement (S21), so an honest observation of another outcome is admitted
        assertDoesNotThrow(()->ActorReports.report(w,report.toBuilder().setActors(1,group.clone().setStableOffsets(1,stable.clone().setOffset(5))).build()));
    }
    @Test void completenessAndExactVersionAreRequired() {
        var identity=ActorProducerIdentity.newBuilder().setProducerId(12).setVersion(5).setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#1"));
        var observation=ActorObservation.newBuilder().setActor("wire").addProducerIdentities(identity);
        var report=ActorCompletionReport.newBuilder().addCompleted(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#1")).addActors(observation).build();
        assertDoesNotThrow(()->ActorReports.report(workload(),report));
        assertThrows(RuntimeException.class,()->ActorReports.report(workload(),report.toBuilder().clearCompleted().build()));
        assertThrows(RuntimeException.class,()->ActorReports.report(workload(),report.toBuilder().addActors(observation).build()));
        assertThrows(RuntimeException.class,()->ActorReports.report(workload(),report.toBuilder().setActors(0,observation.clearProducerIdentities()).build()));
        // an identity is attributed by the action it names, never by its position: one that names none is refused
        assertThrows(RuntimeException.class,()->ActorReports.report(workload(),report.toBuilder().setActors(0,ActorObservation.newBuilder().setActor("wire").addProducerIdentities(identity.clone().clearAction())).build()));
        assertThrows(RuntimeException.class,()->ActorReports.report(workload(),report.toBuilder().setActors(0,observation.addProducerIdentities(identity.setVersion(4))).build()));
    }
    @Test void anAcknowledgementWithoutAnOffsetIsCompletionButNotBelowUnknown() {
        // A relayed DUPLICATE_SEQUENCE_NUMBER completes the batch with Kafka's unknown offset -1; anything lower is malformed.
        var produce=ActorAction.newBuilder().setId("#1").setProduce(ActorProduce.newBuilder().setActor("wire").addRecords(ActorRecordInput.newBuilder().setValue("v").setPartition(WorkloadPartition.newBuilder().setFixed(0)))).build();
        var w=workload().toBuilder().clearActions().addActions(produce).build();
        var ack=ActorAckObservation.newBuilder().setPartition(0).setValue("v");
        var base=ActorCompletionReport.newBuilder().addCompleted(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#1"))
                .addOperationReceipts(ActorClientOperationReceipt.newBuilder().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#1"))
                        .setProduce(ActorProduceReceipt.newBuilder().setActor("wire").addRecords(ActorSentRecord.newBuilder().setTopic("orders").setPartition(0).setOffset(0).setValue("v"))));
        assertDoesNotThrow(()->ActorReports.report(w,base.clone().addActors(ActorObservation.newBuilder().setActor("wire").addAcknowledgements(ack.clone().setOffset(-1))).build()));
        assertThrows(RuntimeException.class,()->ActorReports.report(w,base.clone().addActors(ActorObservation.newBuilder().setActor("wire").addAcknowledgements(ack.clone().setOffset(-2))).build()));
    }
    @Test void interventionReceiptCannotSubstituteAnotherAction() {
        var intervention=InterventionBinding.newBuilder().setCheckpoint("outage").setMode(InterventionMode.INTERVENTION_MODE_EXTERNAL).setActionId("restart").build();
        var binding=ActorBinding.newBuilder().setClientProfile("native").addInterventions(intervention).build();
        var receipt=InterventionReceipt.newBuilder().setBinding(intervention).build();
        assertDoesNotThrow(()->ActorReports.receipt(binding,"outage",receipt));
        assertThrows(RuntimeException.class,()->ActorReports.receipt(binding,"outage",null));
        assertThrows(RuntimeException.class,()->ActorReports.receipt(binding,"other",receipt));
        assertThrows(RuntimeException.class,()->ActorReports.receipt(binding,"outage",receipt.toBuilder().setBinding(intervention.toBuilder().setActionId("different")).build()));
    }
    @Test void everyNativeAdminVerdictMustNameItsResourceAndAction() {
        var admin=ActorTopicAdmin.newBuilder().setActor("wire").setOperation(TopicAdminKind.TOPIC_ADMIN_KIND_DELETE)
                .addResources(ActorTopicAdminResource.newBuilder().setTopic("existing"))
                .addResources(ActorTopicAdminResource.newBuilder().setTopic("missing"));
        var w=workload().toBuilder().clearActions().addActions(ActorAction.newBuilder().setId("#1").setTopicAdmin(admin.setTimeoutMillis(1000))).build();
        var results=ActorTopicAdminObservation.newBuilder().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#1"))
                .addVerdicts(ActorTopicVerdict.newBuilder().setTopic("existing").setErrorCode(0))
                .addVerdicts(ActorTopicVerdict.newBuilder().setTopic("missing").setErrorCode(3));
        var observation=ActorObservation.newBuilder().setActor("wire").addTopicAdminObservations(results);
        var report=ActorCompletionReport.newBuilder().addCompleted(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#1")).addActors(observation).build();
        assertDoesNotThrow(()->ActorReports.report(w,report));
        assertThrows(RuntimeException.class,()->ActorReports.report(w,report.toBuilder().setActors(0,observation.clone().clearTopicAdminObservations()).build()));
        assertThrows(RuntimeException.class,()->ActorReports.report(w,report.toBuilder().setActors(0,observation.clone().setTopicAdminObservations(0,results.clone().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#2")))).build()));
    }
    @Test void nativeReportsRequireActionOrdinalsElapsedWindowAndActualPollValues() {
        var w=ActorWorkload.newBuilder().setTopic("orders")
                .addActors(WorkloadActor.newBuilder().setId("reader").setRole(WorkloadActorRole.WORKLOAD_ACTOR_ROLE_SUBSCRIBED_CONSUMER))
                .addActions(ActorAction.newBuilder().setId("#1").setStartPollWindow(ActorWait.newBuilder().setActor("reader").setTimeoutMillis(1000)))
                .addActions(ActorAction.newBuilder().setId("#2").setJoinPollWindow(ActorRef.newBuilder().setActor("reader")))
                .addActions(ActorAction.newBuilder().setId("#3").setPollNative(ActorPollNative.newBuilder().setActor("reader").setMode(ActorPollMode.ACTOR_POLL_MODE_CONTAINS_VALUE).setValue("v").setTolerateErrors(true).setTimeoutMillis(1000))).build();
        var window=ActorPollWindowObservation.newBuilder().setStart(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#1")).setJoin(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#2")).setElapsedMillis(1000).setPolls(1);
        var poll=ActorNativePollObservation.newBuilder().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#3")).addRecords(ActorRecordObservation.newBuilder().setValue("v"));
        var observation=ActorObservation.newBuilder().setActor("reader").addPollWindows(window).addNativePolls(poll);
        var report=ActorCompletionReport.newBuilder().addCompleted(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#1")).addCompleted(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#2")).addCompleted(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#3")).addActors(observation).build();
        assertDoesNotThrow(()->ActorReports.report(w,report));
        assertThrows(RuntimeException.class,()->ActorReports.report(w,report.toBuilder().setActors(0,observation.clone().setPollWindows(0,window.clone().setElapsedMillis(999))).build()));
        assertThrows(RuntimeException.class,()->ActorReports.report(w,report.toBuilder().setActors(0,observation.clone().setPollWindows(0,window.clone().setPolls(0))).build()));
        assertDoesNotThrow(()->ActorReports.report(w,report.toBuilder().setActors(0,observation.clone().setNativePolls(0,poll.clone().clearRecords())).build()),"what a native poll returned is judged by the definition (ActionAnswerOracle.Polled), so a poll that returned nothing is an honest observation");
        assertThrows(RuntimeException.class,()->ActorReports.report(w,report.toBuilder().setActors(0,observation.clone().setNativePolls(0,poll.clone().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#2")))).build()));
    }
    @Test void nativeDeliveryFailureRequiresAnAttributedCallbackClaim() {
        var attempt=ActorProduceAttempt.newBuilder().setActor("writer").setRecord(ActorRecordInput.newBuilder().setPartition(WorkloadPartition.newBuilder().setFixed(0)).setValue("lost")).setTimeoutMillis(30000);
        var w=ActorWorkload.newBuilder().setTopic("orders").addActors(WorkloadActor.newBuilder().setId("writer"))
                .addActions(ActorAction.newBuilder().setId("#1").setProduceAttempt(attempt)).build();
        var result=ActorProduceAttemptObservation.newBuilder().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#1")).setTopic("orders").setPartition(0).setSucceeded(false).setError("delivery failed").setNativeCallback(true);
        var observation=ActorObservation.newBuilder().setActor("writer").addProduceAttempts(result);
        var report=ActorCompletionReport.newBuilder().addCompleted(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#1")).addActors(observation).build();
        assertDoesNotThrow(()->ActorReports.report(w,report));
        assertThrows(RuntimeException.class,()->ActorReports.report(w,report.toBuilder().setActors(0,observation.clone().clearProduceAttempts()).build()));
        assertThrows(RuntimeException.class,()->ActorReports.report(w,report.toBuilder().setActors(0,observation.clone().setProduceAttempts(0,result.clone().setTopic("other"))).build()));
        assertThrows(RuntimeException.class,()->ActorReports.report(w,report.toBuilder().setActors(0,observation.clone().setProduceAttempts(0,result.clone().setSucceeded(true).clearError())).build()));
    }

    @Test void fixedPrimaryTopicAttemptRequiresActualRetainedOutcome() {
        var attempt=ActorProduceAttempt.newBuilder().setActor("writer").setRecord(ActorRecordInput.newBuilder().setPartition(WorkloadPartition.newBuilder().setFixed(0)).setValue("v")).setTimeoutMillis(1000);
        var w=ActorWorkload.newBuilder().setTopic("orders").addActors(WorkloadActor.newBuilder().setId("writer"))
                .addActions(ActorAction.newBuilder().setId("#1").setProduceAttempt(attempt)).build();
        var result=ActorProduceAttemptObservation.newBuilder().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#1")).setTopic("orders").setPartition(0).setSucceeded(true);
        var report=ActorCompletionReport.newBuilder().addCompleted(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#1")).addActors(ActorObservation.newBuilder().setActor("writer").addProduceAttempts(result)).build();
        assertDoesNotThrow(()->ActorReports.report(w,report));
        assertThrows(RuntimeException.class,()->ActorReports.report(w,report.toBuilder().setActors(0,report.getActors(0).toBuilder().clearProduceAttempts()).build()));
        var retained=ProducerOutcomeReports.domain(report).orElseThrow().receipts().get(0);
        assertEquals(new studio.goodlabs.kafka.kestrel.domain.assertion.ProducerOutcomeReport.Attempt("writer",ActionId.generated(1),"orders",0,true,"",java.util.OptionalInt.empty(),false),retained);
    }

    @Test void commitAttemptRequiresAnAttributedNativeResultBeforeDeadline() {
        var w=ActorWorkload.newBuilder().setTopic("orders").addActors(WorkloadActor.newBuilder().setId("writer"))
                .addActions(ActorAction.newBuilder().setId("#1").setCommitAttempt(ActorCommitAttempt.newBuilder().setActor("writer").setTimeoutMillis(1000))).build();
        var refusal=ActorCommitAttemptObservation.newBuilder().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#1")).setError("producer fenced").setKafkaErrorCode(90).setReturnedBeforeDeadline(true);
        var actor=ActorObservation.newBuilder().setActor("writer").addCommitAttempts(refusal);
        var report=ActorCompletionReport.newBuilder().addCompleted(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#1")).addActors(actor).build();
        assertDoesNotThrow(()->ActorReports.report(w,report));
        assertThrows(RuntimeException.class,()->ActorReports.report(w,report.toBuilder().setActors(0,actor.clone().clearCommitAttempts()).build()));
        assertThrows(RuntimeException.class,()->ActorReports.report(w,report.toBuilder().setActors(0,actor.clone().setCommitAttempts(0,refusal.clone().setReturnedBeforeDeadline(false))).build()));
        assertThrows(RuntimeException.class,()->ActorReports.report(w,report.toBuilder().setActors(0,actor.clone().setCommitAttempts(0,refusal.clone().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#2")))).build()));
        assertThrows(RuntimeException.class,()->ActorReports.report(w,report.toBuilder().setActors(0,actor.clone().addCommitAttempts(refusal)).build()));
    }
    @Test void nativeCommitMustReportItsOwnOrdinal() {
        var w=ActorWorkload.newBuilder().setTopic("orders").addActors(WorkloadActor.newBuilder().setId("reader").setRole(WorkloadActorRole.WORKLOAD_ACTOR_ROLE_CONSUMER))
                .addActions(ActorAction.newBuilder().setId("#1").setCommitConsumed(ActorWait.newBuilder().setActor("reader").setTimeoutMillis(1000))).build();
        var report=ActorCompletionReport.newBuilder().addCompleted(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#1")).addActors(ActorObservation.newBuilder().setActor("reader").addCompletedCommit(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#1"))).build();
        assertDoesNotThrow(()->ActorReports.report(w,report));
        assertThrows(RuntimeException.class,()->ActorReports.report(w,report.toBuilder().setActors(0,report.getActors(0).toBuilder().clearCompletedCommit()).build()));
    }
    @Test void exactSubscriptionReportsRetainOffsetsAndPartitionOrder() {
        var w=ActorWorkload.newBuilder().setTopic("orders").addActors(WorkloadActor.newBuilder().setId("reader").setRole(WorkloadActorRole.WORKLOAD_ACTOR_ROLE_SUBSCRIBED_CONSUMER))
                .addActions(ActorAction.newBuilder().setId("#1").setPollRecords(ActorPollRecords.newBuilder().setActor("reader").setStopAfterRecords(2).setTimeoutMillis(1000))).build();
        var poll=ActorNativePollObservation.newBuilder().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#1"))
                .addRecords(ActorRecordObservation.newBuilder().setPartition(1).setOffset(2).setValue("b"))
                .addRecords(ActorRecordObservation.newBuilder().setPartition(0).setOffset(1).setValue("a"));
        var obs=ActorObservation.newBuilder().setActor("reader").addNativePolls(poll);
        var report=ActorCompletionReport.newBuilder().addCompleted(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#1")).addActors(obs).build();
        assertDoesNotThrow(()->ActorReports.report(w,report));
        // the offsets and the order of what a poll returned are judged by the definition (ActionAnswerOracle.Polled), so another offset is admitted here
        assertDoesNotThrow(()->ActorReports.report(w,report.toBuilder().setActors(0,obs.clone().setNativePolls(0,poll.clone().setRecords(0,poll.getRecords(0).toBuilder().setOffset(3)))).build()));
        assertThrows(RuntimeException.class,()->ActorReports.report(w,report.toBuilder().setActors(0,obs.clone().clearNativePolls()).build()), "a poll with no receipt is never admitted");
    }

    @Test void directPollMustRetainSparseOffsetsAndSameActorListOffsets() {
        var w=ActorWorkload.newBuilder().setTopic("orders").addActors(WorkloadActor.newBuilder().setId("reader").setRole(WorkloadActorRole.WORKLOAD_ACTOR_ROLE_DIRECT_CONSUMER))
                .addActions(ActorAction.newBuilder().setId("#1").setPollRecords(ActorPollRecords.newBuilder().setActor("reader").setStopAfterRecords(1).setTimeoutMillis(1000)))
                .addActions(ActorAction.newBuilder().setId("#2").setNativeListOffset(ActorNativeListOffset.newBuilder().setActor("reader").setPartition(0).setTimestamp(-1).setTimeoutMillis(1000))).build();
        var poll=ActorNativePollObservation.newBuilder().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#1")).addRecords(ActorRecordObservation.newBuilder().setPartition(0).setOffset(2).setValue("v"));
        var obs=ActorObservation.newBuilder().setActor("reader").addNativePolls(poll).addNativeListOffsets(ActorListOffsetObservation.newBuilder().setTopic("orders").setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#2")).setPartition(0).setOffset(5));
        var report=ActorCompletionReport.newBuilder().addCompleted(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#1")).addCompleted(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#2")).addActors(obs).build();
        assertDoesNotThrow(()->ActorReports.report(w,report));
        assertThrows(RuntimeException.class,()->ActorReports.report(w,report.toBuilder().setActors(0,obs.clone().clearNativePolls()).build()));
        assertDoesNotThrow(()->ActorReports.report(w,report.toBuilder().setActors(0,obs.clone().setNativePolls(0,poll.clone().setRecords(0,poll.getRecords(0).toBuilder().setOffset(0)))).build()), "the offsets a poll returned are judged by the definition");
        assertThrows(RuntimeException.class,()->ActorReports.report(w,report.toBuilder().setActors(0,obs.clone().clearNativeListOffsets()).build()));
    }
    @Test void manualCommitRetainsConsumedRecordAndNativeOffsetOutcome() {
        var w=ActorWorkload.newBuilder().setTopic("orders").addActors(WorkloadActor.newBuilder().setId("reader").setRole(WorkloadActorRole.WORKLOAD_ACTOR_ROLE_MANUAL_GROUP_CONSUMER))
                .addActions(ActorAction.newBuilder().setId("#1").setPollRecords(ActorPollRecords.newBuilder().setActor("reader").setStopAfterRecords(1).setTimeoutMillis(1000)))
                .addActions(ActorAction.newBuilder().setId("#2").setCommitRecord(ActorCommitRecord.newBuilder().setActor("reader").setPartition(0).setOffset(3).setTimeoutMillis(1000)))
                .addActions(ActorAction.newBuilder().setId("#3").setNativeListOffset(ActorNativeListOffset.newBuilder().setActor("reader").setPartition(0).setTimestamp(-2).setTimeoutMillis(1000))).build();
        var poll=ActorNativePollObservation.newBuilder().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#1")).addRecords(ActorRecordObservation.newBuilder().setPartition(0).setOffset(3).setValue("r3")).addRecords(ActorRecordObservation.newBuilder().setPartition(0).setOffset(4).setValue("r4"));
        var obs=ActorObservation.newBuilder().setActor("reader").addNativePolls(poll).addCommittedRecords(ActorCommittedRecordObservation.newBuilder().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#2")).setPartition(0).setOffset(3)).addNativeListOffsets(ActorListOffsetObservation.newBuilder().setTopic("orders").setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#3")).setPartition(0).setOffset(7));
        var report=ActorCompletionReport.newBuilder().addCompleted(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#1")).addCompleted(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#2")).addCompleted(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#3")).addActors(obs).build();
        assertDoesNotThrow(()->ActorReports.report(w,report));
        assertThrows(RuntimeException.class,()->ActorReports.report(w,report.toBuilder().setActors(0,obs.clone().clearCommittedRecords()).build()));
    }

    @Test void exactMetadataRejectsAbsentOrContradictoryEvidence() {
        var expectation=ActorWireMetadata.newBuilder().setActor("wire").setTopic("orders").setVersion(12).setTimeoutMillis(1000);
        var w=workload().toBuilder().clearActions().addActions(ActorAction.newBuilder().setId("#1").setWireMetadata(expectation)).build();
        var actual=ActorWireMetadataObservation.newBuilder().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#1")).setTopic("orders").setTopicError(0).addBrokers(0).addBrokers(1)
                .addPartitions(MetadataPartitionObservation.newBuilder().setPartition(0).setErrorCode(0).setLeader(0).addReplicas(7).addOfflineReplicas(7));
        var obs=ActorObservation.newBuilder().setActor("wire").addWireMetadata(actual);
        var report=ActorCompletionReport.newBuilder().addCompleted(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#1")).addActors(obs).build();
        assertDoesNotThrow(()->ActorReports.report(w,report));
        assertThrows(RuntimeException.class,()->ActorReports.report(w,report.toBuilder().setActors(0,obs.clone().clearWireMetadata()).build()));
        assertThrows(RuntimeException.class,()->ActorReports.report(w,report.toBuilder().setActors(0,obs.clone().addWireMetadata(actual)).build()));
        for(var wrong:java.util.List.of(actual.clone().clearTopicError(),actual.clone().clearBrokers(),actual.clone().setPartitions(0,actual.getPartitions(0).toBuilder().clearErrorCode()))) {
            assertThrows(RuntimeException.class,()->ActorReports.report(w,report.toBuilder().setActors(0,obs.clone().setWireMetadata(0,wrong)).build()));
        }
    }
    @Test void firstFetchReadinessRequiresOnePositiveWriteClaim() {
        var w=workload().toBuilder().clearActions().addActions(ActorAction.newBuilder().setId("#1").setAwaitDirectFetch(ActorWait.newBuilder().setActor("wire").setTimeoutMillis(1000))).build();
        var r=ActorFetchStartObservation.newBuilder().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#1")).setWritten(true).setPollCalls(1);
        var obs=ActorObservation.newBuilder().setActor("wire").addFetchStarts(r);
        var report=ActorCompletionReport.newBuilder().addCompleted(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#1")).addActors(obs).build();
        assertDoesNotThrow(()->ActorReports.report(w,report));
        assertThrows(RuntimeException.class,()->ActorReports.report(w,report.toBuilder().setActors(0,obs.clone().clearFetchStarts()).build()));
        assertThrows(RuntimeException.class,()->ActorReports.report(w,report.toBuilder().setActors(0,obs.clone().setFetchStarts(0,r.clone().setWritten(false))).build()));
        assertThrows(RuntimeException.class,()->ActorReports.report(w,report.toBuilder().setActors(0,obs.clone().setFetchStarts(0,r.clone().setPollCalls(0))).build()));
    }
    @Test void partitionedOffsetReceiptsAreRequiredOnePerRequestAndNameTheRequestsPartitions(){
        var p0=ActorPartitionOffset.newBuilder().setPartition(0).setOffset(100).setError(0).build();
        var p1=ActorPartitionOffset.newBuilder().setPartition(1).setOffset(101).setError(-1).build();
        var action=ActorPartitionedOffsetCommit.newBuilder().setActor("committer").setTimeoutMillis(1000).addOffsets(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActorCommitOffset.newBuilder().setPartition(0).setOffset(100)).addOffsets(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActorCommitOffset.newBuilder().setPartition(1).setOffset(101));
        var w=ActorWorkload.newBuilder().setTopic("orders").addActions(ActorAction.newBuilder().setId("#1").setPartitionedOffsetCommit(action)).build();
        var result=ActorPartitionedOffsetObservation.newBuilder().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#1")).setTopic("orders").addResults(p0).addResults(p1).build();
        var obs=ActorObservation.newBuilder().setActor("committer").addPartitionedOffsets(result).build();
        assertDoesNotThrow(()->PartitionedOffsetReports.validate(w,obs));
        // a request with no receipt, a duplicate one and one naming other partitions are refused at admission
        assertThrows(RuntimeException.class,()->PartitionedOffsetReports.validate(w,obs.toBuilder().clearPartitionedOffsets().build()));
        assertThrows(RuntimeException.class,()->PartitionedOffsetReports.validate(w,obs.toBuilder().addPartitionedOffsets(result).build()));
        assertThrows(RuntimeException.class,()->PartitionedOffsetReports.validate(w,obs.toBuilder().setPartitionedOffsets(0,result.toBuilder().clearResults().addResults(p1).addResults(p0)).build()));
        assertThrows(RuntimeException.class,()->PartitionedOffsetReports.validate(w,obs.toBuilder().setPartitionedOffsets(0,result.toBuilder().clearResults().addResults(p0)).build()));
        // what the partitions answered is judged, not admitted: a differing answer reaches the oracle as a claim
        var differing=result.toBuilder().setResults(1,p1.toBuilder().setError(0)).build();
        assertDoesNotThrow(()->PartitionedOffsetReports.validate(w,obs.toBuilder().setPartitionedOffsets(0,differing).build()));
        var claim=PartitionedOffsetReports.domain(ActorCompletionReport.newBuilder().addActors(obs.toBuilder().setPartitionedOffsets(0,differing)).build()).orElseThrow();
        assertEquals(0,claim.receipts().get(0).results().get(1).error());
        assertTrue(PartitionedOffsetReports.domain(ActorCompletionReport.newBuilder().addActors(obs.toBuilder().clearPartitionedOffsets()).build()).isEmpty());
    }
}
