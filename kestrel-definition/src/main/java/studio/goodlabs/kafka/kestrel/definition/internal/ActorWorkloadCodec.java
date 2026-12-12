// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.definition.internal;

import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import studio.goodlabs.kafka.kestrel.domain.identity.TopicRef;
import studio.goodlabs.kafka.kestrel.domain.kafka.CoordinatorKey;
import studio.goodlabs.kafka.kestrel.domain.kafka.CoordinatorKind;
import studio.goodlabs.kafka.kestrel.domain.kafka.CoordinatorRoute;
import studio.goodlabs.kafka.kestrel.domain.kafka.GroupOffsetResult;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;

/** Representation codec for the concrete actor-plan vocabulary (not an execution engine), shared by the host and the Java engine. */
public final class ActorWorkloadCodec {
    private ActorWorkloadCodec() {}
    public static RemoteProto.ActorPartitionOffset partitionOffset(studio.goodlabs.kafka.kestrel.domain.kafka.PartitionOffsetResult r){var b=RemoteProto.ActorPartitionOffset.newBuilder().setPartition(r.partition()).setError(r.error()).setAbsent(r.absent());if(r.offset()>=0)b.setOffset(r.offset());return b.build();}
    public static studio.goodlabs.kafka.kestrel.domain.kafka.PartitionOffsetResult partitionOffset(RemoteProto.ActorPartitionOffset r){boolean offered=r.hasOffset();if(r.getAbsent()==offered)throw new IllegalArgumentException("a partition offset is either absent or has an offset");return new studio.goodlabs.kafka.kestrel.domain.kafka.PartitionOffsetResult(r.getPartition(),offered?r.getOffset():-1,r.getError(),r.getAbsent());}
    public static RemoteProto.GroupOffsetResult groupOffset(GroupOffsetResult r){var b=RemoteProto.GroupOffsetResult.newBuilder().setGroup(r.group()).setErrorCode(r.error());r.offset().ifPresent(b::setOffset);return b.build();}
    public static GroupOffsetResult groupOffset(RemoteProto.GroupOffsetResult r){if(!r.hasErrorCode())throw new IllegalArgumentException("missing group offset error");return new GroupOffsetResult(r.getGroup(),r.getErrorCode(),r.hasOffset()?java.util.OptionalLong.of(r.getOffset()):java.util.OptionalLong.empty());}
    public static RemoteProto.ActorWorkload encode(ActorWorkload plan) {
        var b=RemoteProto.ActorWorkload.newBuilder().setTopic(plan.topic()).addAllInterventionCheckpoints(plan.interventionCheckpoints()).setInitiallyAbsentPartitions(plan.initiallyAbsentPartitions());
        for(var actor:plan.actors()) { var actorBuilder=RemoteProto.WorkloadActor.newBuilder().setId(actor.id())
                .setRole(RemoteProto.WorkloadActorRole.valueOf("WORKLOAD_ACTOR_ROLE_"+actor.role().name()))
                .setGroup(actor.group()).setCooperative(actor.cooperative()).setMaxInflight(actor.maxInflight()).setTransactionalId(actor.transactionalId()).setInputTopic(actor.inputTopic()).setCompression(actor.compression()).setInstanceId(actor.instanceId()).setSessionTimeoutMillis(actor.sessionTimeoutMillis()).setHeartbeatMillis(actor.heartbeatMillis()).setMetadataMinAgeMillis(actor.metadataMinAgeMillis()).setTransactionTimeoutMillis(actor.transactionTimeoutMillis()).setIdempotentDeliveryMillis(actor.idempotentDeliveryMillis()).setRetryFirstReadEof(actor.retryFirstReadEof()).setMetadataMaxAgeMillis(actor.metadataMaxAgeMillis());
            actor.producerProfile().ifPresent(p->actorBuilder.setProducerProfile(RemoteProto.ProducerProfile.newBuilder().setDeliveryMillis(p.deliveryMillis()).setRequestMillis(p.requestMillis()).setOverheadMillis(p.overheadMillis()).setRecordRetries(p.recordRetries())));
            b.addActors(actorBuilder);
        }
        var form=ActionRefs.formOf(plan.actions());
        for(var planned:plan.actions()) b.addActions(action(planned,form));
        return b.build();
    }
    /** One planned action in the given wire form: an id-form action carries its id, a legacy-ordinal one none. */
    public static RemoteProto.ActorAction action(studio.goodlabs.kafka.kestrel.domain.scenario.PlannedAction planned,ActionRefs.Form form) {
        {
            var action=planned.action();
            var w=RemoteProto.ActorAction.newBuilder();
            if(form==ActionRefs.Form.ID) w.setId(planned.id().value());
            if(action instanceof Open a) w.setOpen(ref(a.actor()));
            else if(action instanceof OpenSubscription a) w.setOpenSubscription(RemoteProto.ActorOpenSubscription.newBuilder().setActor(a.actor()).addAllTopics(a.topics()).setMetadataMinAgeMillis(a.metadataMinAgeMillis()).setMetadataMaxAgeMillis(a.metadataMaxAgeMillis()).setFetchMaxWaitMillis(a.fetchMaxWaitMillis()));
            else if(action instanceof PollTopicRecords a) {var pb=RemoteProto.ActorPollTopicRecords.newBuilder().setActor(a.actor()).setTolerateErrors(a.tolerateErrors()).setTimeoutMillis(a.timeoutMillis());a.records().forEach(r->pb.addRecords(RemoteProto.TopicOffsetValue.newBuilder().setTopic(r.topic()).setPartition(r.partition()).setOffset(r.offset()).setValue(r.value())));w.setPollTopicRecords(pb);}
            else if(action instanceof CheckConsumerErrors a){var c=RemoteProto.ActorCheckConsumerErrors.newBuilder().setActor(a.actor()).setNonRetriable(a.nonRetriable()).setTimeoutMillis(a.timeoutMillis());a.expectedError().ifPresent(c::setExpectedError);w.setCheckConsumerErrors(c);}
            else if(action instanceof CaptureLeaderEpoch a){var c=RemoteProto.ActorCaptureLeaderEpoch.newBuilder().setActor(a.actor()).setPartition(a.partition()).setIncrement(a.increment()).setTimeoutMillis(a.timeoutMillis());a.prior().ifPresent(x->c.setPrior(ActionRefs.encode(x,form)));w.setCaptureLeaderEpoch(c);}
            else if(action instanceof EpochEndOffset a) w.setEpochEndOffset(RemoteProto.ActorEpochEndOffset.newBuilder().setActor(a.actor()).setPartition(a.partition()).setCurrent(ActionRefs.encode(a.current(),form)).setRequested(ActionRefs.encode(a.requested(),form)).setExpectedEndOffset(a.expectedEndOffset()).setTimeoutMillis(a.timeoutMillis()));
            else if(action instanceof SetFetchPaused a) w.setSetFetchPaused(RemoteProto.ActorSetFetchPaused.newBuilder().setActor(a.actor()).addAllPartitions(a.partitions()).setPaused(a.paused()));
            else if(action instanceof WaitInterval a) w.setWaitInterval(RemoteProto.ActorWaitInterval.newBuilder().setDurationMillis(a.durationMillis()));
            else if(action instanceof OpenDiscovery a) {
                var d=RemoteProto.ActorOpenDiscovery.newBuilder().setActor(a.actor()).setAllowAutoCreation(a.allowAutoCreation()).setDeliveryMillis(a.deliveryMillis()).setMetadataMinAgeMillis(a.metadataMinAgeMillis()).setMetadataMaxAgeMillis(a.metadataMaxAgeMillis());a.unknownTopicRetries().ifPresent(d::setUnknownTopicRetries);w.setOpenDiscovery(d);
            } else if(action instanceof AwaitDiscovery a) w.setAwaitDiscovery(RemoteProto.ActorAwaitDiscovery.newBuilder().setActor(a.actor()).setRequirePendingProduce(a.requirePendingProduce()).setTimeoutMillis(a.timeoutMillis()));
            else if(action instanceof OpenGroupConsumer a) w.setOpenGroupConsumer(RemoteProto.ActorOpenGroupConsumer.newBuilder().setActor(a.actor()).setReset(RemoteProto.DirectResetPolicy.valueOf("DIRECT_RESET_POLICY_"+a.reset().name())).setMetadataMinAgeMillis(a.metadataMinAgeMillis()).setMetadataMaxAgeMillis(a.metadataMaxAgeMillis()));
            else if(action instanceof OpenKeyedProducer a)w.setOpenKeyedProducer(RemoteProto.ActorOpenKeyedProducer.newBuilder().setActor(a.actor()).setMetadataMinAgeMillis(a.metadataMinAgeMillis()).setMetadataMaxAgeMillis(a.metadataMaxAgeMillis()));
            else if(action instanceof ProduceKeyed a){var keyed=RemoteProto.ActorProduceKeyed.newBuilder().setActor(a.actor()).setBatchSize(a.batchSize()).setPartitionLimit(a.partitionLimit()).addAllRequiredPartitions(a.requiredPartitions()).setTimeoutMillis(a.timeoutMillis());a.records().forEach(r->keyed.addRecords(RemoteProto.KeyedInputRecord.newBuilder().setKey(r.key()).setValue(r.value())));w.setProduceKeyed(keyed);}
            else if(action instanceof PollProduced a)w.setPollProduced(RemoteProto.ActorPollProduced.newBuilder().setActor(a.actor()).setProducer(a.producer()).setProduce(ActionRefs.encode(a.produce(),form)).setTimeoutMillis(a.timeoutMillis()));
            else if(action instanceof CommitRecord a) w.setCommitRecord(RemoteProto.ActorCommitRecord.newBuilder().setActor(a.actor()).setPartition(a.partition()).setOffset(a.offset()).setTimeoutMillis(a.timeoutMillis()));
            else if(action instanceof PollNative a) w.setPollNative(RemoteProto.ActorPollNative.newBuilder().setActor(a.actor()).setMode(RemoteProto.ActorPollMode.valueOf("ACTOR_POLL_MODE_"+a.mode().name())).setValue(a.value()).setTolerateErrors(a.tolerateErrors()).setTimeoutMillis(a.timeoutMillis()));
            else if(action instanceof CommitConsumed a) w.setCommitConsumed(waitFor(a.actor(),a.timeoutMillis()));
            else if(action instanceof OpenAbandonablePoll a) w.setOpenAbandonablePoll(RemoteProto.ActorOpenAbandonablePoll.newBuilder().setActor(a.actor()).setFetchMaxWaitMillis(a.fetchMaxWaitMillis()));
            else if(action instanceof ResetAbandonablePoll a) w.setResetAbandonablePoll(waitFor(a.actor(),a.timeoutMillis()));
            else if(action instanceof StartPollWindow a) w.setStartPollWindow(waitFor(a.actor(),a.durationMillis()));
            else if(action instanceof JoinPollWindow a) w.setJoinPollWindow(ref(a.actor()));
            else if(action instanceof OpenDirectConsumer a) {
                var p=RemoteProto.ActorOpenDirectConsumer.newBuilder().setActor(a.actor()).setReset(RemoteProto.DirectResetPolicy.valueOf("DIRECT_RESET_POLICY_"+a.reset().name())).setMaxPartitionBytes(a.maxPartitionBytes()).setMetadataMinAgeMillis(a.metadataMinAgeMillis()).setMetadataMaxAgeMillis(a.metadataMaxAgeMillis());
                a.partitions().forEach(x->p.addPartitions(RemoteProto.DirectPartitionPosition.newBuilder().setPartition(x.partition()).setOffset(x.offset()))); w.setOpenDirectConsumer(p);
            } else if(action instanceof PollRecords a) {
                var p=RemoteProto.ActorPollRecords.newBuilder().setActor(a.actor()).setExpectedError(a.expectedError()).setTimeoutMillis(a.timeoutMillis()).setAllowTrailing(a.allowTrailing()).setUnorderedValues(a.unorderedValues()).setPositionsOnly(a.positionsOnly()).setErrorPolicy(a.errorPolicy()==PollErrors.STRICT?RemoteProto.PollErrorPolicy.POLL_ERROR_POLICY_UNSPECIFIED:RemoteProto.PollErrorPolicy.valueOf("POLL_ERROR_POLICY_"+a.errorPolicy().name()));
                a.records().forEach(x->p.addRecords(RemoteProto.DirectOffsetValue.newBuilder().setPartition(x.partition()).setOffset(x.offset()).setValue(x.value()))); w.setPollRecords(p);
            } else if(action instanceof EstablishRouting a) w.setEstablishRouting(RemoteProto.ActorEstablishRouting.newBuilder().setActor(a.actor()).setGroup(a.group()).setTransactionalId(a.transactionalId()).setTimeoutMillis(a.timeoutMillis()));
            else if(action instanceof MemberRequest a) w.setMemberRequest(RemoteProto.ActorMemberRequest.newBuilder().setActor(a.actor()).setOperation(RemoteProto.MemberOperation.valueOf("MEMBER_OPERATION_"+a.operation().name())).setMemberActor(a.memberActor()).setGenerationActor(a.generationActor()).setExpectedError(a.expectedError()).setOutstanding(a.outstanding()).setTimeoutMillis(a.timeoutMillis()));
            else if(action instanceof AwaitMemberRequest a) w.setAwaitMemberRequest(RemoteProto.ActorRequestReference.newBuilder().setActor(a.actor()).setStart(ActionRefs.encode(a.start(),form)));
            else if(action instanceof OpenRawProducer a) w.setOpenRawProducer(RemoteProto.ActorRef.newBuilder().setActor(a.actor()));
            else if(action instanceof StartRawProduce a) w.setStartRawProduce(RemoteProto.ActorStartRawProduce.newBuilder().setActor(a.actor()).setPartition(a.partition()).setValue(a.value()).setRequestMillis(a.requestMillis()).setTimeoutMillis(a.timeoutMillis()));
            else if(action instanceof AwaitRawProduce a) w.setAwaitRawProduce(RemoteProto.ActorAwaitRawProduce.newBuilder().setActor(a.actor()).setStart(ActionRefs.encode(a.start(),form)).setResponseError(a.responseError()).setDisconnectWitnessMillis(a.disconnectWitnessMillis()));
            else if(action instanceof CheckRawConnection a) w.setCheckRawConnection(RemoteProto.ActorRequestReference.newBuilder().setActor(a.actor()).setStart(ActionRefs.encode(a.start(),form)));
            else if(action instanceof ControllerExchange a) w.setControllerExchange(RemoteProto.ActorControllerExchange.newBuilder().setActor(a.actor()).setCreate(a.create()).setBroker(a.broker()).setTopicPrefix(a.topicPrefix()).setAttempts(a.attempts()).setRefresh(a.refresh()).setTimeoutMillis(a.timeoutMillis()));
            else if(action instanceof TopicAdmin a) {
                var c=RemoteProto.ActorTopicAdmin.newBuilder().setActor(a.actor()).setOperation(RemoteProto.TopicAdminKind.valueOf("TOPIC_ADMIN_KIND_"+a.kind().name())).setTimeoutMillis(a.timeoutMillis()).setValidateOnly(a.validateOnly()).setRoute((a.route()==AdminRoute.NATIVE?RemoteProto.AdminRoute.ADMIN_ROUTE_UNSPECIFIED:RemoteProto.AdminRoute.valueOf("ADMIN_ROUTE_"+a.route().name())));
                a.version().ifPresent(c::setVersion);
                a.resources().forEach(t->c.addResources(RemoteProto.ActorTopicAdminResource.newBuilder().setTopic(t.topic()).setPartitions(t.partitions()).setConfigKey(t.configKey()).setConfigValue(t.configValue()).setExpectedError(t.expectedError()))); w.setTopicAdmin(c);
            } else if(action instanceof CreateTopics a) {
                var c=RemoteProto.ActorCreateTopics.newBuilder().setActor(a.actor()).setValidateOnly(a.validateOnly()).setTimeoutMillis(a.timeoutMillis());
                a.topics().forEach(t->c.addTopics(RemoteProto.ActorTopicCreation.newBuilder().setTopic(t.topic()).setPartitions(t.partitions()).setExpectedError(t.expectedError()))); w.setCreateTopics(c);
            } else if(action instanceof WireInitProducerId a) w.setWireInitProducerId(RemoteProto.ActorWireInitProducerId.newBuilder().setActor(a.actor()).setVersion(a.version()).setTimeoutMillis(a.timeoutMillis()));
            else if(action instanceof PartitionedOffsetCommit a) w.setPartitionedOffsetCommit(RemoteProto.ActorPartitionedOffsetCommit.newBuilder().setActor(a.actor()).setTimeoutMillis(a.timeoutMillis()).addAllChecks(a.checks().stream().map(ActorWorkloadCodec::partitionOffset).toList()));
            else if(action instanceof PartitionedOffsetFetch a) w.setPartitionedOffsetFetch(RemoteProto.ActorPartitionedOffsetFetch.newBuilder().setActor(a.actor()).setTimeoutMillis(a.timeoutMillis()).addAllChecks(a.checks().stream().map(ActorWorkloadCodec::partitionOffset).toList()));
            else if(action instanceof BatchOffsetFetch a) w.setBatchOffsetFetch(RemoteProto.ActorBatchOffsetFetch.newBuilder().setActor(a.actor()).setPartition(a.partition()).setTimeoutMillis(a.timeoutMillis()).addAllGroups(a.groups().stream().map(ActorWorkloadCodec::groupOffset).toList()));
            else if(action instanceof BindGroupCoordinator a) w.setBindGroupCoordinator(RemoteProto.ActorBindGroupCoordinator.newBuilder().setActor(a.actor()).setLookupActor(a.lookupActor()).setLookup(ActionRefs.encode(a.lookup(),form)).setTimeoutMillis(a.timeoutMillis()));
            else if(action instanceof LookupCoordinator a) {
                var x=RemoteProto.ActorLookupCoordinator.newBuilder().setActor(a.actor()).setKind(RemoteProto.CoordinatorKind.valueOf("COORDINATOR_KIND_"+a.kind().name())).setVersion(a.version()).setRetryRetriable(a.retryRetriable()).setTimeoutMillis(a.timeoutMillis());
                a.keys().forEach(key->x.addKeys(RemoteProto.CoordinatorKeyExpectation.newBuilder().setKey(key.key()).setExpectedError(key.expectedError())));w.setLookupCoordinator(x);
            }
            else if(action instanceof InitAtCoordinator a)w.setInitAtCoordinator(RemoteProto.ActorInitAtCoordinator.newBuilder().setActor(a.actor()).setLookup(ActionRefs.encode(a.lookup(),form)).setKey(a.key()).setRoute(RemoteProto.CoordinatorRoute.valueOf("COORDINATOR_ROUTE_"+a.route().name())).setExpectedError(a.expectedError()).setTimeoutMillis(a.timeoutMillis()));
            else if(action instanceof NativeListOffset a) w.setNativeListOffset(RemoteProto.ActorNativeListOffset.newBuilder().setActor(a.actor()).setPartition(a.partition()).setTimestamp(a.timestamp()).setExpectedOffset(a.expectedOffset()).setTimeoutMillis(a.timeoutMillis()));
            else if(action instanceof WireListOffset a) w.setWireListOffset(RemoteProto.ActorWireListOffset.newBuilder().setActor(a.actor()).setPartition(a.partition()).setVersion(a.version()).setTimestamp(a.timestamp()).setExpectedOffset(a.expectedOffset()).setTimeoutMillis(a.timeoutMillis()).setTopic(a.topic().wire()));
            else if(action instanceof Close a) w.setClose(ref(a.actor()));
            else if(action instanceof ObserveProducerIdentity a) w.setObserveProducerIdentity(RemoteProto.ActorWait.newBuilder().setActor(a.actor()).setTimeoutMillis(a.timeoutMillis()));
            else if(action instanceof AwaitDirectFetch a) w.setAwaitDirectFetch(RemoteProto.ActorWait.newBuilder().setActor(a.actor()).setTimeoutMillis(a.timeoutMillis()));
            else if(action instanceof ExternalOpen a)w.setExternalOpen(RemoteProto.ActorExternalOpen.newBuilder().setActor(a.actor()).setRuntime(a.runtime()).setRole(RemoteProto.ExternalNativeRole.valueOf("EXTERNAL_NATIVE_ROLE_"+a.role().name())).setReadCount(a.readCount()).setTimeoutMillis(a.timeoutMillis()));
            else if(action instanceof ExternalSend a)w.setExternalSend(RemoteProto.ActorExternalSend.newBuilder().setActor(a.actor()).addAllValues(a.values()).setTimeoutMillis(a.timeoutMillis()).setRequireAcknowledgments(a.requireAcknowledgments()));
            else if(action instanceof ExternalFinish a)w.setExternalFinish(RemoteProto.ActorExternalFinish.newBuilder().setActor(a.actor()).addAllValues(a.values()).setTimeoutMillis(a.timeoutMillis()));
            else if(action instanceof ProbeApiVersions a)w.setProbeApiVersions(RemoteProto.ActorProbeApiVersions.newBuilder().setActor(a.actor()).addAllApis(a.apis()).setTimeoutMillis(a.timeoutMillis()));
            else if(action instanceof MetadataPipeline a)w.setMetadataPipeline(RemoteProto.ActorMetadataPipeline.newBuilder().setActor(a.actor()).setMode(RemoteProto.MetadataPipelineMode.valueOf("METADATA_PIPELINE_MODE_"+a.mode().name())).addAllTopics(a.topics()).setTimeoutMillis(a.timeoutMillis()));
            else if(action instanceof WireMetadata a) {
                var m=RemoteProto.ActorWireMetadata.newBuilder().setActor(a.actor()).setTopic(a.topic()).setVersion(a.version()).setExpectedTopicError(a.expectedTopicError()).addAllAbsentBrokers(a.absentBrokers()).setTimeoutMillis(a.timeoutMillis()).setAllowAutoCreation(a.allowAutoCreation()).setRetryFreshTransport(a.retryFreshTransport());
                for(var p:a.partitions()) { var x=RemoteProto.MetadataPartitionExpectation.newBuilder().setPartition(p.partition()).setErrorCode(p.error()).addAllRequiredReplicas(p.requiredReplicas()).addAllRequiredOfflineReplicas(p.requiredOfflineReplicas()); p.leader().ifPresent(x::setLeader); m.addPartitions(x); }
                w.setWireMetadata(m);
            }
            else if(action instanceof Metadata a) w.setMetadata(ref(a.actor()));
            else if(action instanceof Produce a) w.setProduce(produce(a.actor(),a.records()).toBuilder().setTimeoutMillis(a.timeoutMillis()).setTopic(a.topic().wire()));
            else if(action instanceof QueueProduce a) w.setQueueProduce(produce(a.actor(),a.records()));
            else if(action instanceof AwaitAcks a) w.setAwaitAcks(waitFor(a.actor(),a.timeoutMillis()));
            else if(action instanceof NoAcks a) w.setNoAcks(waitFor(a.actor(),a.durationMillis()));
            else if(action instanceof AwaitAssignment a) {
                var assignments=RemoteProto.ActorAssignments.newBuilder().addAllPartitions(a.partitions()).setTimeoutMillis(a.timeoutMillis());
                a.assignments().forEach(x->assignments.addAssignments(RemoteProto.ActorAssignment.newBuilder().setActor(x.actor()).setCount(x.count())));
                w.setAwaitAssignment(assignments);
            } else if(action instanceof BindPartition a) w.setBindPartition(RemoteProto.ActorPartitionBinding.newBuilder().setActor(a.actor()).setName(a.name()));
            else if(action instanceof AwaitValues a) w.setAwaitValues(RemoteProto.ActorValues.newBuilder().setActor(a.actor()).addAllValues(a.values()).setTimeoutMillis(a.timeoutMillis()).setExact(a.exact()));
            else if(action instanceof CheckRevocations a) {
                var revocations=RemoteProto.ActorRevocations.newBuilder().setActor(a.actor());
                a.events().forEach(e->revocations.addEvents(RemoteProto.ActorRevocation.newBuilder().addAllPartitions(e.stream().map(ActorWorkloadCodec::partition).toList())));
                w.setCheckRevocations(revocations);
            } else if(action instanceof Checkpoint a) w.setCheckpoint(RemoteProto.AwaitWorkloadCheckpointStep.newBuilder().setName(a.name()));
            else if(action instanceof BeginTransaction a) w.setBeginTransaction(ref(a.actor()));
            else if(action instanceof WireAcksProduce a)w.setWireAcksProduce(RemoteProto.ActorWireAcksProduce.newBuilder().setActor(a.actor()).setPartition(a.partition()).setVersion(a.version()).setAcks(a.acks()).setValue(a.value()).setMode(RemoteProto.AcksMode.valueOf("ACKS_MODE_"+a.mode().name())).setTimeoutMillis(a.timeoutMillis()).setTopic(a.topic().wire()));
            else if(action instanceof ResolveTransaction a){var c=RemoteProto.ActorResolveTransaction.newBuilder().setActor(a.actor()).setProduceMillis(a.produceMillis()).setProduceRetryMillis(a.produceRetryMillis()).setCommitMillis(a.commitMillis()).setRetryCommit(a.retryCommit()).setAbortMillis(a.abortMillis()).setRequireAbort(a.requireAbort());a.lastRecord().ifPresent(r->c.setLastRecord(record(r)));w.setResolveTransaction(c);}
            else if(action instanceof SettleTransaction a)w.setSettleTransaction(RemoteProto.ActorSettleTransaction.newBuilder().setActor(a.actor()).setPrior(ActionRefs.encode(a.prior(),form)));
            else if(action instanceof RecoverTransaction a){var c=RemoteProto.ActorRecoverTransaction.newBuilder().setActor(a.actor()).setPriorActor(a.priorActor()).setPrior(ActionRefs.encode(a.prior(),form)).setInput(a.input()).setOutput(a.output()).setTimeoutMillis(a.timeoutMillis());a.record().ifPresent(r->c.setRecord(record(r)));w.setRecoverTransaction(c);}
            else if(action instanceof EndTransaction a) w.setEndTransaction(RemoteProto.ActorEndTransaction.newBuilder().setActor(a.actor()).setCommit(a.commit()).setTimeoutMillis(a.timeoutMillis()).setRetryMillis(a.retryMillis()));
            else if(action instanceof SeedRecord a) w.setSeedRecord(RemoteProto.ActorSeedRecord.newBuilder().setTopic(a.topic()).setPartition(a.partition()).setValue(a.value()).setTimeoutMillis(a.timeoutMillis()));
            else if(action instanceof ProcessOne a) w.setProcessOne(RemoteProto.ActorProcessOne.newBuilder().setActor(a.actor()).setInput(a.input()).setOutput(a.output()).setTimeoutMillis(a.timeoutMillis()));
            else if(action instanceof FinalizedFeature a) w.setFinalizedFeature(RemoteProto.ActorFinalizedFeature.newBuilder().setFeature(a.feature()).setLevel(a.level()).setTimeoutMillis(a.timeoutMillis()));
            else if(action instanceof TransactionExchange a) {
                var x=RemoteProto.ActorTransactionExchange.newBuilder().setActor(a.actor()).setOperation(RemoteProto.ClassicTransactionOperation.valueOf("CLASSIC_TRANSACTION_OPERATION_"+a.operation().name())).setOutcome(RemoteProto.WireOutcome.valueOf("WIRE_OUTCOME_"+a.outcome().name())).setValue(a.value()).setEpochDelta(a.epochDelta()).setRequireNewIdentity(a.requireNewIdentity()).setTimeoutMillis(a.timeoutMillis());
                if(a.outcome()==WireOutcome.EXACT) x.setErrorCode(a.errorCode()); a.commit().ifPresent(x::setCommit);
                a.version().ifPresent(x::setVersion); a.transactionTimeoutMillis().ifPresent(x::setTransactionTimeoutMillis); w.setTransactionExchange(x);
            }
            else if(action instanceof ProduceAttempt a) {
                w.setProduceAttempt(RemoteProto.ActorProduceAttempt.newBuilder().setActor(a.actor()).setRecord(record(a.record())).setOutcome(RemoteProto.ProducerAttemptOutcome.valueOf("PRODUCER_ATTEMPT_OUTCOME_"+a.outcome().name())).addAllErrorCodes(a.errorCodes().stream().sorted().toList()).setTimeoutMillis(a.timeoutMillis()).setRetryMillis(a.retryMillis()).setTopic(a.topic()));
            } else if(action instanceof FailedCommit a) {
                var refusal=RemoteProto.ActorFailedCommit.newBuilder().setActor(a.actor()).setTimeoutMillis(a.timeoutMillis());
                a.expectedError().ifPresent(refusal::setExpectedError); w.setFailedCommit(refusal);
            }
            else if(action instanceof AbandonTransaction a) w.setAbandonTransaction(RemoteProto.ActorAbandonTransaction.newBuilder().setActor(a.actor()).setAttemptAbort(a.attemptAbort()).setTimeoutMillis(a.timeoutMillis()));
            else if(action instanceof ReadValuesWindow a) w.setReadValuesWindow(RemoteProto.ActorReadValuesWindow.newBuilder().setPartition(a.partition()).setIsolation(RemoteProto.ReadIsolation.valueOf("READ_ISOLATION_"+a.isolation().name())).addAllValues(a.values()).setDurationMillis(a.durationMillis()).addAllOptionalValues(a.optionalValues().stream().sorted().toList()).setLogWitness(a.logWitness()).setTopic(a.topic()));
            else if(action instanceof StageTransactionalOffset a) w.setStageTransactionalOffset(RemoteProto.ActorStageTransactionalOffset.newBuilder().setTransactionActor(a.transactionActor()).setGroupActor(a.groupActor()).setOffset(a.offset()).setTimeoutMillis(a.timeoutMillis()));
            else if(action instanceof StableOffsetFetch a) {var f=RemoteProto.ActorStableOffsetFetch.newBuilder().setActor(a.actor()).setPartitionError(a.partitionError()).setTimeoutMillis(a.timeoutMillis()).setRetryUnstable(a.retryUnstable());a.offset().ifPresent(f::setOffset);w.setStableOffsetFetch(f);}
            else if(action instanceof ProtocolProbePair a) w.setProtocolProbePair(ProtocolProbeCodec.encode(a));
            else if(action instanceof ScopedTopicExchange a) w.setScopedTopicExchange(RemoteProto.ActorScopedTopicExchange.newBuilder().setActor(a.actor()).putAllValues(new java.util.TreeMap<>(a.values())).setMetadataTimeoutMillis(a.metadataTimeoutMillis()).setTimeoutMillis(a.timeoutMillis()));
            else if(action instanceof ShareCoordinatorLookup a) w.setShareCoordinatorLookup(RemoteProto.ActorShareCoordinatorLookup.newBuilder().setActor(a.actor()).setKey(StateQueryCodec.shareKey(a.key())).setTimeoutMillis(a.timeoutMillis()));
            else if(action instanceof StartTransactionInit a) w.setStartTransactionInit(RemoteProto.ActorStartTransactionInit.newBuilder().setActor(a.actor()).setTimeoutMillis(a.timeoutMillis()));
            else if(action instanceof AwaitTransactionInit a) w.setAwaitTransactionInit(RemoteProto.ActorAwaitTransactionInit.newBuilder().setActor(a.actor()).setStart(ActionRefs.encode(a.start(),form)).setRequireSuccess(a.requireSuccess()));
            else if(action instanceof ProbeSupersededTransaction a) w.setProbeSupersededTransaction(RemoteProto.ActorProbeSupersededTransaction.newBuilder().setActor(a.actor()).setPeerActor(a.peerActor()).setValue(a.value()).setTimeoutMillis(a.timeoutMillis()));
            else if(action instanceof OffsetRequest a){var q=RemoteProto.ActorOffsetRequest.newBuilder().setActor(a.actor()).setGroup(a.group()).setMode(RemoteProto.OffsetMode.valueOf("OFFSET_MODE_"+a.mode().name())).setErrorCode(a.error()).setTimeoutMillis(a.timeoutMillis());a.start().ifPresent(x->q.setStart(ActionRefs.encode(x,form)));a.offset().ifPresent(q::setOffset);w.setOffsetRequest(q);}
            else if(action instanceof GroupExchange a) {
                var g=RemoteProto.ActorGroupExchange.newBuilder().setActor(a.actor()).setOperation(RemoteProto.ClassicGroupOperation.valueOf("CLASSIC_GROUP_OPERATION_"+a.operation().name())).setExpectedError(a.expectedError()).setMemberless(a.memberless()).setTimeoutMillis(a.timeoutMillis()).setCoordinatorWitness(a.coordinatorWitness());
                a.offset().ifPresent(g::setOffset); w.setGroupExchange(g);
            }
            else if(action instanceof WireConnect a) w.setWireConnect(RemoteProto.ActorWireConnect.newBuilder().setActor(a.actor()).setPartition(a.partition()).setTimeoutMillis(a.timeoutMillis()).setRouteTopic(a.routeTopic()));
            else if(action instanceof WirePartitionRead a) {var r=RemoteProto.ActorWirePartitionRead.newBuilder().setActor(a.actor()).setPartition(a.partition()).setOperation(RemoteProto.PartitionReadOperation.valueOf("PARTITION_READ_OPERATION_"+a.operation().name())).setVersion(a.version()).setCurrentEpoch(a.currentEpoch()).setExpectedError(a.expectedError()).setTimeoutMillis(a.timeoutMillis()).setFetchOffset(a.fetchOffset()).setRequireRecords(a.requireRecords()).setRequiredToken(a.requiredToken()).setTopic(a.topic().wire());a.expectedHighWatermark().ifPresent(r::setExpectedHighWatermark);a.metadata().ifPresent(x->r.setMetadata(ActionRefs.encode(x,form)));w.setWirePartitionRead(r);}
            else if(action instanceof WireThrottleProbe a){var c=RemoteProto.ActorWireThrottleProbe.newBuilder().setActor(a.actor()).setApi(RemoteProto.ThrottleApi.valueOf("THROTTLE_API_"+a.api().name())).setPartition(a.partition()).setVersion(a.version()).setValue(a.value()).setTimeoutMillis(a.timeoutMillis());a.expectedMillis().ifPresent(c::setExpectedMillis);w.setWireThrottleProbe(c);}
            else if(action instanceof NativeTimedProduce a){var c=RemoteProto.ActorNativeTimedProduce.newBuilder().setActor(a.actor()).setPartition(a.partition()).setValue(a.value()).setMinimumMillis(a.minimumMillis()).setTimeoutMillis(a.timeoutMillis());a.maximumExclusiveMillis().ifPresent(c::setMaximumExclusiveMillis);a.observedThrottleMillis().ifPresent(c::setObservedThrottleMillis);w.setNativeTimedProduce(c);}
            else if(action instanceof WireBatchProduce a){var c=RemoteProto.ActorWireBatchProduce.newBuilder().setActor(a.actor()).setVersion(a.version()).setAcks(a.acks()).setTimeoutMillis(a.timeoutMillis());a.entities().forEach(e->c.addEntities(RemoteProto.ProduceEntityExpectation.newBuilder().setPartition(RemoteProto.TopicPartitionRef.newBuilder().setTopic(e.partition().topic()).setPartition(e.partition().partition())).setValue(e.value()).addAllErrors(e.errors().stream().sorted().toList())));w.setWireBatchProduce(c);}
            else if(action instanceof WireProduce a) w.setWireProduce(RemoteProto.ActorWireProduce.newBuilder().setActor(a.actor()).setPartition(a.partition()).setVersion(a.version()).setValue(a.value()).setExpectedError(a.expectedError()).setTimeoutMillis(a.timeoutMillis()).setTopic(a.topic().wire()));
            else if(action instanceof NoCommittedRecords a) w.setNoCommittedRecords(RemoteProto.ActorNoCommittedRecords.newBuilder().setPartition(a.partition()).setDurationMillis(a.durationMillis()).setTopic(a.topic().wire()));
            else if(action instanceof ReadTopics a) {
                var read=RemoteProto.ActorReadTopics.newBuilder().setIsolation(RemoteProto.ReadIsolation.valueOf("READ_ISOLATION_"+a.isolation().name())).setTimeoutMillis(a.timeoutMillis());
                for(var topic:a.topics()) {
                    var out=RemoteProto.ActorReadTopics.TopicRead.newBuilder().setTopic(topic.topic());
                    for(var record:topic.records()) {
                        var r=RemoteProto.CatalogueExpectedRecord.newBuilder().setPartition(record.partition()).setOffset(record.offset()).setValue(record.value());
                        if(record.key()!=null)r.setKey(record.key());out.addRecords(r);
                    }
                    read.addTopics(out);
                }
                w.setReadTopics(read);
            }
            else if(action instanceof Readback a) {
                var read=RemoteProto.CatalogueReadback.newBuilder().setIsolation(RemoteProto.ReadIsolation.valueOf("READ_ISOLATION_"+a.isolation().name()));
                for(var record:a.records()) {
                    var r=RemoteProto.CatalogueExpectedRecord.newBuilder().setPartition(record.partition()).setOffset(record.offset()).setValue(record.value());
                    if(record.key()!=null) r.setKey(record.key()); read.addRecords(r);
                }
                w.setReadback(read);
            } else throw new IllegalArgumentException("unknown actor action");
            return w.build();
        }
    }
    public static ActorWorkload decode(RemoteProto.ActorWorkload wire) {
        rejectUnknown(wire);
        var form=ActionRefs.formOf(wire);
        var actors=wire.getActorsList().stream().map(a->new Actor(a.getId(),switch(a.getRole()) {
            case WORKLOAD_ACTOR_ROLE_PRODUCER -> Role.PRODUCER;
            case WORKLOAD_ACTOR_ROLE_CONSUMER -> Role.CONSUMER;
            case WORKLOAD_ACTOR_ROLE_TRANSACTIONAL_PRODUCER -> Role.TRANSACTIONAL_PRODUCER;
            case WORKLOAD_ACTOR_ROLE_IDEMPOTENT_PRODUCER -> Role.IDEMPOTENT_PRODUCER;
            case WORKLOAD_ACTOR_ROLE_WIRE -> Role.WIRE;
            case WORKLOAD_ACTOR_ROLE_CLASSIC_GROUP_WIRE -> Role.CLASSIC_GROUP_WIRE;
            case WORKLOAD_ACTOR_ROLE_CLASSIC_TRANSACTION_WIRE -> Role.CLASSIC_TRANSACTION_WIRE;
            case WORKLOAD_ACTOR_ROLE_GROUP_TRANSACTION -> Role.GROUP_TRANSACTION;
            case WORKLOAD_ACTOR_ROLE_DIRECT_CONSUMER -> Role.DIRECT_CONSUMER;
            case WORKLOAD_ACTOR_ROLE_SUBSCRIBED_CONSUMER -> Role.SUBSCRIBED_CONSUMER;
            case WORKLOAD_ACTOR_ROLE_EXTERNAL_NATIVE -> Role.EXTERNAL_NATIVE;
            case WORKLOAD_ACTOR_ROLE_MANUAL_GROUP_CONSUMER -> Role.MANUAL_GROUP_CONSUMER;
            default -> throw new IllegalArgumentException("unknown actor role");
        },a.getGroup(),a.getCooperative(),a.getMaxInflight(),a.getTransactionalId(),a.getInputTopic(),a.getCompression(),a.getInstanceId(),a.getSessionTimeoutMillis(),a.getHeartbeatMillis(),a.hasProducerProfile()?java.util.Optional.of(new ProducerProfile(a.getProducerProfile().getDeliveryMillis(),a.getProducerProfile().getRequestMillis(),a.getProducerProfile().getOverheadMillis(),a.getProducerProfile().getRecordRetries())):java.util.Optional.empty(),a.getMetadataMinAgeMillis(),a.getTransactionTimeoutMillis(),a.getIdempotentDeliveryMillis(),a.getRetryFirstReadEof(),a.getMetadataMaxAgeMillis())).toList();
        return new ActorWorkload(wire.getTopic(),actors,planned(wire,form),wire.getInterventionCheckpointsList(),wire.getInitiallyAbsentPartitions());
    }
    private static List<studio.goodlabs.kafka.kestrel.domain.scenario.PlannedAction> planned(RemoteProto.ActorWorkload wire,ActionRefs.Form form) {
        var all=new java.util.ArrayList<studio.goodlabs.kafka.kestrel.domain.scenario.PlannedAction>();
        int position=0;
        for(var w:wire.getActionsList()) {
            position++;
            var id=form==ActionRefs.Form.ID?studio.goodlabs.kafka.kestrel.domain.identity.ActionId.parse(w.getId()):studio.goodlabs.kafka.kestrel.domain.identity.ActionId.legacy(position);
            all.add(new studio.goodlabs.kafka.kestrel.domain.scenario.PlannedAction(id,action(w,form)));
        }
        return all;
    }
    /** One action, with every reference it holds read in the given form. */
    public static Action action(RemoteProto.ActorAction w,ActionRefs.Form form) {
        return switch(w.getKindCase()) {
            case OPEN -> new Open(w.getOpen().getActor());
            case POLL_NATIVE -> { var a=w.getPollNative(); if(a.getMode()==RemoteProto.ActorPollMode.ACTOR_POLL_MODE_UNSPECIFIED || a.getMode()==RemoteProto.ActorPollMode.UNRECOGNIZED) throw new IllegalArgumentException("missing native poll mode"); yield new PollNative(a.getActor(),PollMode.valueOf(a.getMode().name().substring("ACTOR_POLL_MODE_".length())),a.getValue(),a.getTolerateErrors(),a.getTimeoutMillis()); }
            case OPEN_SUBSCRIPTION -> {var a=w.getOpenSubscription();yield new OpenSubscription(a.getActor(),a.getTopicsList(),a.getMetadataMinAgeMillis(),a.getMetadataMaxAgeMillis(),a.getFetchMaxWaitMillis());}
            case POLL_TOPIC_RECORDS -> {var a=w.getPollTopicRecords();yield new PollTopicRecords(a.getActor(),a.getRecordsList().stream().map(r->{if(!r.hasOffset())throw new IllegalArgumentException("missing topic poll offset");return new TopicOffsetValue(r.getTopic(),r.getPartition(),r.getOffset(),r.getValue());}).toList(),a.getTolerateErrors(),a.getTimeoutMillis());}
            case CHECK_CONSUMER_ERRORS -> {var a=w.getCheckConsumerErrors();yield new CheckConsumerErrors(a.getActor(),a.hasExpectedError()?java.util.OptionalInt.of(a.getExpectedError()):java.util.OptionalInt.empty(),a.getNonRetriable(),a.getTimeoutMillis());}
            case CAPTURE_LEADER_EPOCH -> {var a=w.getCaptureLeaderEpoch();yield new CaptureLeaderEpoch(a.getActor(),a.getPartition(),ActionRefs.decodeOptional(a.hasPrior(),a.getPrior(),form),a.getIncrement(),a.getTimeoutMillis());}
            case EPOCH_END_OFFSET -> {var a=w.getEpochEndOffset();yield new EpochEndOffset(a.getActor(),a.getPartition(),ActionRefs.decode(a.getCurrent(),form),ActionRefs.decode(a.getRequested(),form),a.getExpectedEndOffset(),a.getTimeoutMillis());}
            case SET_FETCH_PAUSED -> {var a=w.getSetFetchPaused();yield new SetFetchPaused(a.getActor(),a.getPartitionsList(),a.getPaused());}
            case WAIT_INTERVAL -> new WaitInterval(w.getWaitInterval().getDurationMillis());
            case OPEN_DISCOVERY -> {var a=w.getOpenDiscovery();yield new OpenDiscovery(a.getActor(),a.getAllowAutoCreation(),a.hasUnknownTopicRetries()?java.util.OptionalInt.of(a.getUnknownTopicRetries()):java.util.OptionalInt.empty(),a.getDeliveryMillis(),a.getMetadataMinAgeMillis(),a.getMetadataMaxAgeMillis());}
            case AWAIT_DISCOVERY -> {var a=w.getAwaitDiscovery();yield new AwaitDiscovery(a.getActor(),a.getRequirePendingProduce(),a.getTimeoutMillis());}
            case OPEN_GROUP_CONSUMER -> { var a=w.getOpenGroupConsumer(); yield new OpenGroupConsumer(a.getActor(),switch (a.getReset()) { case DIRECT_RESET_POLICY_EARLIEST -> ResetPolicy.EARLIEST; case DIRECT_RESET_POLICY_LATEST -> ResetPolicy.LATEST; case DIRECT_RESET_POLICY_NONE -> ResetPolicy.NONE; default -> throw new IllegalArgumentException("explicit group reset policy required"); },a.getMetadataMinAgeMillis(),a.getMetadataMaxAgeMillis()); }
            case OPEN_KEYED_PRODUCER -> {var a=w.getOpenKeyedProducer();yield new OpenKeyedProducer(a.getActor(),a.getMetadataMinAgeMillis(),a.getMetadataMaxAgeMillis());}
            case PRODUCE_KEYED -> {var a=w.getProduceKeyed();yield new ProduceKeyed(a.getActor(),a.getRecordsList().stream().map(r->new KeyedRecord(r.getKey(),r.getValue())).toList(),a.getBatchSize(),a.getPartitionLimit(),a.getRequiredPartitionsList(),a.getTimeoutMillis());}
            case POLL_PRODUCED -> {var a=w.getPollProduced();yield new PollProduced(a.getActor(),a.getProducer(),ActionRefs.decode(a.getProduce(),form),a.getTimeoutMillis());}
            case COMMIT_RECORD -> { var a=w.getCommitRecord(); if(!a.hasOffset()) throw new IllegalArgumentException("commit offset missing"); yield new CommitRecord(a.getActor(),a.getPartition(),a.getOffset(),a.getTimeoutMillis()); }
            case COMMIT_CONSUMED -> new CommitConsumed(w.getCommitConsumed().getActor(),w.getCommitConsumed().getTimeoutMillis());
            case OPEN_ABANDONABLE_POLL -> new OpenAbandonablePoll(w.getOpenAbandonablePoll().getActor(),w.getOpenAbandonablePoll().getFetchMaxWaitMillis());
            case RESET_ABANDONABLE_POLL -> new ResetAbandonablePoll(w.getResetAbandonablePoll().getActor(),w.getResetAbandonablePoll().getTimeoutMillis());
            case START_POLL_WINDOW -> new StartPollWindow(w.getStartPollWindow().getActor(),w.getStartPollWindow().getTimeoutMillis());
            case JOIN_POLL_WINDOW -> new JoinPollWindow(w.getJoinPollWindow().getActor());
            case OPEN_DIRECT_CONSUMER -> {
                var a=w.getOpenDirectConsumer();
                if(a.getPartitionsList().stream().anyMatch(p->!p.hasOffset())) throw new IllegalArgumentException("initial offset missing");
                var reset=switch(a.getReset()) { case DIRECT_RESET_POLICY_EARLIEST -> ResetPolicy.EARLIEST; case DIRECT_RESET_POLICY_LATEST -> ResetPolicy.LATEST; case DIRECT_RESET_POLICY_NONE -> ResetPolicy.NONE; default -> throw new IllegalArgumentException("reset policy missing"); };
                yield new OpenDirectConsumer(a.getActor(),a.getPartitionsList().stream().map(p->new DirectPartition(p.getPartition(),p.getOffset())).toList(),reset,a.getMaxPartitionBytes(),a.getMetadataMinAgeMillis(),a.getMetadataMaxAgeMillis());
            }
            case POLL_RECORDS -> {
                var a=w.getPollRecords(); if(!a.hasExpectedError() || a.getRecordsList().stream().anyMatch(r->!r.hasOffset())) throw new IllegalArgumentException("poll expectation missing");
                yield new PollRecords(a.getActor(),a.getRecordsList().stream().map(r->new OffsetValue(r.getPartition(),r.getOffset(),r.getValue())).toList(),a.getExpectedError(),a.getTimeoutMillis(),a.getAllowTrailing(),a.getUnorderedValues(),switch(a.getErrorPolicy()){case POLL_ERROR_POLICY_UNSPECIFIED -> PollErrors.STRICT;case POLL_ERROR_POLICY_DATA_LOSS_ONLY -> PollErrors.DATA_LOSS_ONLY;case POLL_ERROR_POLICY_ANY -> PollErrors.ANY;default -> throw new IllegalArgumentException("unknown poll error policy");},a.getPositionsOnly());
            }
            case ESTABLISH_ROUTING -> { var a=w.getEstablishRouting(); yield new EstablishRouting(a.getActor(),a.getGroup(),a.getTransactionalId(),a.getTimeoutMillis()); }
            case MEMBER_REQUEST -> {var a=w.getMemberRequest();if(!a.hasExpectedError() || a.getOperation()==RemoteProto.MemberOperation.MEMBER_OPERATION_UNSPECIFIED || a.getOperation()==RemoteProto.MemberOperation.UNRECOGNIZED)throw new IllegalArgumentException("missing member operation/error");yield new MemberRequest(a.getActor(),MemberOperation.valueOf(a.getOperation().name().substring("MEMBER_OPERATION_".length())),a.getMemberActor(),a.getGenerationActor(),a.getExpectedError(),a.getOutstanding(),a.getTimeoutMillis());}
            case AWAIT_MEMBER_REQUEST -> {var a=w.getAwaitMemberRequest();yield new AwaitMemberRequest(a.getActor(),ActionRefs.decode(a.getStart(),form));}
            case OPEN_RAW_PRODUCER -> new OpenRawProducer(w.getOpenRawProducer().getActor());
            case START_RAW_PRODUCE -> {var a=w.getStartRawProduce();yield new StartRawProduce(a.getActor(),a.getPartition(),a.getValue(),a.getRequestMillis(),a.getTimeoutMillis());}
            case AWAIT_RAW_PRODUCE -> {var a=w.getAwaitRawProduce();if(!a.hasResponseError())throw new IllegalArgumentException("missing raw response error");yield new AwaitRawProduce(a.getActor(),ActionRefs.decode(a.getStart(),form),a.getResponseError(),a.getDisconnectWitnessMillis());}
            case CHECK_RAW_CONNECTION -> {var a=w.getCheckRawConnection();yield new CheckRawConnection(a.getActor(),ActionRefs.decode(a.getStart(),form));}
            case CONTROLLER_EXCHANGE -> {var a=w.getControllerExchange();if(!a.hasBroker())throw new IllegalArgumentException("missing controller broker");yield new ControllerExchange(a.getActor(),a.getCreate(),a.getBroker(),a.getTopicPrefix(),a.getAttempts(),a.getRefresh(),a.getTimeoutMillis());}
            case TOPIC_ADMIN -> { var a=w.getTopicAdmin(); if(a.getResourcesList().stream().anyMatch(t->!t.hasExpectedError())) throw new IllegalArgumentException("topic verdict missing"); yield new TopicAdmin(a.getActor(),TopicAdminKind.valueOf(a.getOperation().name().substring("TOPIC_ADMIN_KIND_".length())),a.getResourcesList().stream().map(t->new TopicAdminResource(t.getTopic(),t.getPartitions(),t.getConfigKey(),t.getConfigValue(),t.getExpectedError())).toList(),a.getTimeoutMillis(),a.getValidateOnly(),(a.getRoute()==RemoteProto.AdminRoute.ADMIN_ROUTE_UNSPECIFIED?AdminRoute.NATIVE:AdminRoute.valueOf(a.getRoute().name().substring("ADMIN_ROUTE_".length()))),a.hasVersion()?java.util.OptionalInt.of(a.getVersion()):java.util.OptionalInt.empty()); }
            case CREATE_TOPICS -> { var a=w.getCreateTopics(); if(a.getTopicsList().stream().anyMatch(t->!t.hasExpectedError())) throw new IllegalArgumentException("topic verdict missing"); yield new CreateTopics(a.getActor(),a.getTopicsList().stream().map(t->new TopicCreation(t.getTopic(),t.getPartitions(),t.getExpectedError())).toList(),a.getValidateOnly(),a.getTimeoutMillis()); }
            case WIRE_INIT_PRODUCER_ID -> {
                var a=w.getWireInitProducerId(); if(!a.hasVersion()) throw new IllegalArgumentException("InitProducerId version missing");
                yield new WireInitProducerId(a.getActor(),a.getVersion(),a.getTimeoutMillis());
            }
            case PARTITIONED_OFFSET_COMMIT -> {var a=w.getPartitionedOffsetCommit();yield new PartitionedOffsetCommit(a.getActor(),a.getChecksList().stream().map(ActorWorkloadCodec::partitionOffset).toList(),a.getTimeoutMillis());}
            case PARTITIONED_OFFSET_FETCH -> {var a=w.getPartitionedOffsetFetch();yield new PartitionedOffsetFetch(a.getActor(),a.getChecksList().stream().map(ActorWorkloadCodec::partitionOffset).toList(),a.getTimeoutMillis());}
            case BATCH_OFFSET_FETCH -> {var a=w.getBatchOffsetFetch();yield new BatchOffsetFetch(a.getActor(),a.getPartition(),a.getGroupsList().stream().map(ActorWorkloadCodec::groupOffset).toList(),a.getTimeoutMillis());}
            case BIND_GROUP_COORDINATOR -> {var a=w.getBindGroupCoordinator();yield new BindGroupCoordinator(a.getActor(),a.getLookupActor(),ActionRefs.decode(a.getLookup(),form),a.getTimeoutMillis());}
            case LOOKUP_COORDINATOR -> {var a=w.getLookupCoordinator();yield new LookupCoordinator(a.getActor(),coordinatorKind(a.getKind()),a.getVersion(),coordinatorKeys(a.getKeysList()),a.getRetryRetriable(),a.getTimeoutMillis());}
            case INIT_AT_COORDINATOR -> {var a=w.getInitAtCoordinator();if(!a.hasExpectedError())throw new IllegalArgumentException("missing InitProducerID error expectation");yield new InitAtCoordinator(a.getActor(),ActionRefs.decode(a.getLookup(),form),a.getKey(),coordinatorRoute(a.getRoute()),a.getExpectedError(),a.getTimeoutMillis());}
            case NATIVE_LIST_OFFSET -> {var a=w.getNativeListOffset();if(!a.hasTimestamp() || !a.hasExpectedOffset())throw new IllegalArgumentException("native ListOffsets expectation missing");yield new NativeListOffset(a.getActor(),a.getPartition(),a.getTimestamp(),a.getExpectedOffset(),a.getTimeoutMillis());}
            case WIRE_LIST_OFFSET -> {
                var a=w.getWireListOffset(); if(!a.hasTimestamp() || !a.hasExpectedOffset()) throw new IllegalArgumentException("ListOffsets expectation missing");
                yield new WireListOffset(a.getActor(),a.getPartition(),a.getVersion(),a.getTimestamp(),a.getExpectedOffset(),a.getTimeoutMillis(),TopicRef.fromWire(a.getTopic()));
            }
            case CLOSE -> new Close(w.getClose().getActor());
            case OBSERVE_PRODUCER_IDENTITY -> {var a=w.getObserveProducerIdentity();yield new ObserveProducerIdentity(a.getActor(),a.getTimeoutMillis());}
            case AWAIT_DIRECT_FETCH -> new AwaitDirectFetch(w.getAwaitDirectFetch().getActor(),w.getAwaitDirectFetch().getTimeoutMillis());
            case EXTERNAL_OPEN -> {var a=w.getExternalOpen();yield new ExternalOpen(a.getActor(),a.getRuntime(),switch(a.getRole()){case EXTERNAL_NATIVE_ROLE_PRODUCER -> ExternalRole.PRODUCER;case EXTERNAL_NATIVE_ROLE_CONSUMER -> ExternalRole.CONSUMER;default -> throw new IllegalArgumentException("missing external role");},a.getReadCount(),a.getTimeoutMillis());}
            case EXTERNAL_SEND -> {var a=w.getExternalSend();yield new ExternalSend(a.getActor(),a.getValuesList(),a.getTimeoutMillis(),a.getRequireAcknowledgments());}
            case EXTERNAL_FINISH -> {var a=w.getExternalFinish();yield new ExternalFinish(a.getActor(),a.getValuesList(),a.getTimeoutMillis());}
            case PROBE_API_VERSIONS -> {var a=w.getProbeApiVersions();yield new ProbeApiVersions(a.getActor(),a.getApisList(),a.getTimeoutMillis());}
            case METADATA_PIPELINE -> {var a=w.getMetadataPipeline();if(a.getMode()==RemoteProto.MetadataPipelineMode.METADATA_PIPELINE_MODE_UNSPECIFIED || a.getMode()==RemoteProto.MetadataPipelineMode.UNRECOGNIZED)throw new IllegalArgumentException("missing pipeline mode");yield new MetadataPipeline(a.getActor(),PipelineMode.valueOf(a.getMode().name().substring("METADATA_PIPELINE_MODE_".length())),a.getTopicsList(),a.getTimeoutMillis());}
            case WIRE_METADATA -> {
                var a=w.getWireMetadata(); if(!a.hasExpectedTopicError() || a.getPartitionsList().stream().anyMatch(p->!p.hasErrorCode())) throw new IllegalArgumentException("missing Metadata verdict");
                yield new WireMetadata(a.getActor(),a.getTopic(),a.getVersion(),a.getExpectedTopicError(),a.getPartitionsList().stream().map(p->new MetadataPartition(p.getPartition(),p.getErrorCode(),p.hasLeader()?java.util.OptionalInt.of(p.getLeader()):java.util.OptionalInt.empty(),p.getRequiredReplicasList(),p.getRequiredOfflineReplicasList())).toList(),a.getAbsentBrokersList(),a.getTimeoutMillis(),a.getAllowAutoCreation(),a.getRetryFreshTransport());
            }
            case METADATA -> new Metadata(w.getMetadata().getActor());
            case PRODUCE -> new Produce(w.getProduce().getActor(),records(w.getProduce()),w.getProduce().getTimeoutMillis(),TopicRef.fromWire(w.getProduce().getTopic()));
            case QUEUE_PRODUCE -> {
                if(w.getQueueProduce().getTimeoutMillis()!=0) throw new IllegalArgumentException("queue timeout belongs to AwaitAcks");
                if(!w.getQueueProduce().getTopic().isEmpty()) throw new IllegalArgumentException("queued Produce addresses the primary topic only");
                yield new QueueProduce(w.getQueueProduce().getActor(),records(w.getQueueProduce()));
            }
            case AWAIT_ACKS -> new AwaitAcks(w.getAwaitAcks().getActor(),w.getAwaitAcks().getTimeoutMillis());
            case NO_ACKS -> new NoAcks(w.getNoAcks().getActor(),w.getNoAcks().getTimeoutMillis());
            case AWAIT_ASSIGNMENT -> new AwaitAssignment(w.getAwaitAssignment().getAssignmentsList().stream().map(a->new Assignment(a.getActor(),a.getCount())).toList(),
                    w.getAwaitAssignment().getPartitionsList(),w.getAwaitAssignment().getTimeoutMillis());
            case BIND_PARTITION -> new BindPartition(w.getBindPartition().getActor(),w.getBindPartition().getName());
            case AWAIT_VALUES -> new AwaitValues(w.getAwaitValues().getActor(),w.getAwaitValues().getValuesList(),w.getAwaitValues().getTimeoutMillis(),w.getAwaitValues().getExact());
            case CHECK_REVOCATIONS -> new CheckRevocations(w.getCheckRevocations().getActor(),w.getCheckRevocations().getEventsList().stream().map(e->e.getPartitionsList().stream().map(ActorWorkloadCodec::partition).toList()).toList());
            case CHECKPOINT -> new Checkpoint(w.getCheckpoint().getName());
            case BEGIN_TRANSACTION -> new BeginTransaction(w.getBeginTransaction().getActor());
            case WIRE_ACKS_PRODUCE -> {var a=w.getWireAcksProduce();if(!a.hasAcks() || a.getMode()==RemoteProto.AcksMode.ACKS_MODE_UNSPECIFIED || a.getMode()==RemoteProto.AcksMode.UNRECOGNIZED)throw new IllegalArgumentException("missing acknowledgment mode");yield new WireAcksProduce(a.getActor(),a.getPartition(),a.getVersion(),a.getAcks(),a.getValue(),AcksMode.valueOf(a.getMode().name().substring("ACKS_MODE_".length())),a.getTimeoutMillis(),TopicRef.fromWire(a.getTopic()));}
            case RESOLVE_TRANSACTION -> {var a=w.getResolveTransaction();if(!a.hasRetryCommit() || !a.hasRequireAbort())throw new IllegalArgumentException("missing resolution policy");yield new ResolveTransaction(a.getActor(),a.hasLastRecord()?Optional.of(record(a.getLastRecord())):Optional.empty(),a.getProduceMillis(),a.getProduceRetryMillis(),a.getCommitMillis(),a.getRetryCommit(),a.getAbortMillis(),a.getRequireAbort());}
            case SETTLE_TRANSACTION -> new SettleTransaction(w.getSettleTransaction().getActor(),ActionRefs.decode(w.getSettleTransaction().getPrior(),form));
            case RECOVER_TRANSACTION -> {var a=w.getRecoverTransaction();yield new RecoverTransaction(a.getActor(),a.getPriorActor(),ActionRefs.decode(a.getPrior(),form),a.hasRecord()?Optional.of(record(a.getRecord())):Optional.empty(),a.getInput(),a.getOutput(),a.getTimeoutMillis());}
            case END_TRANSACTION -> {
                var end=w.getEndTransaction();
                if(!end.hasCommit()) throw new IllegalArgumentException("transaction outcome must be explicit");
                yield new EndTransaction(end.getActor(),end.getCommit(),end.getTimeoutMillis(),end.getRetryMillis());
            }
            case SEED_RECORD -> new SeedRecord(w.getSeedRecord().getTopic(),w.getSeedRecord().getPartition(),w.getSeedRecord().getValue(),w.getSeedRecord().getTimeoutMillis());
            case PROCESS_ONE -> new ProcessOne(w.getProcessOne().getActor(),w.getProcessOne().getInput(),w.getProcessOne().getOutput(),w.getProcessOne().getTimeoutMillis());
            case FINALIZED_FEATURE -> { var a=w.getFinalizedFeature(); if(!a.hasLevel()) throw new IllegalArgumentException("feature level missing"); yield new FinalizedFeature(a.getFeature(),a.getLevel(),a.getTimeoutMillis()); }
            case TRANSACTION_EXCHANGE -> {
                var a=w.getTransactionExchange();
                if(a.getOperation()==RemoteProto.ClassicTransactionOperation.CLASSIC_TRANSACTION_OPERATION_UNSPECIFIED || a.getOperation()==RemoteProto.ClassicTransactionOperation.UNRECOGNIZED || a.getOutcome()==RemoteProto.WireOutcome.WIRE_OUTCOME_UNSPECIFIED || a.getOutcome()==RemoteProto.WireOutcome.UNRECOGNIZED || (a.getOutcome()==RemoteProto.WireOutcome.WIRE_OUTCOME_EXACT)!=a.hasErrorCode()) throw new IllegalArgumentException("missing transaction exchange operation or outcome");
                yield new TransactionExchange(a.getActor(),TransactionOperation.valueOf(a.getOperation().name().substring("CLASSIC_TRANSACTION_OPERATION_".length())),WireOutcome.valueOf(a.getOutcome().name().substring("WIRE_OUTCOME_".length())),a.getErrorCode(),a.getValue(),a.hasCommit()?java.util.Optional.of(a.getCommit()):java.util.Optional.empty(),a.getEpochDelta(),a.getRequireNewIdentity(),a.getTimeoutMillis(),a.hasVersion()?java.util.OptionalInt.of(a.getVersion()):java.util.OptionalInt.empty(),a.hasTransactionTimeoutMillis()?java.util.OptionalInt.of(a.getTransactionTimeoutMillis()):java.util.OptionalInt.empty());
            }
            case PRODUCE_ATTEMPT -> {
                var a=w.getProduceAttempt(); if(!a.hasRecord() || a.getOutcome()==RemoteProto.ProducerAttemptOutcome.PRODUCER_ATTEMPT_OUTCOME_UNSPECIFIED || a.getOutcome()==RemoteProto.ProducerAttemptOutcome.UNRECOGNIZED) throw new IllegalArgumentException("missing Produce outcome");
                yield new ProduceAttempt(a.getActor(),record(a.getRecord()),AttemptOutcome.valueOf(a.getOutcome().name().substring("PRODUCER_ATTEMPT_OUTCOME_".length())),java.util.Set.copyOf(a.getErrorCodesList()),a.getTimeoutMillis(),a.getRetryMillis(),a.getTopic());
            }
            case FAILED_COMMIT -> new FailedCommit(w.getFailedCommit().getActor(),w.getFailedCommit().getTimeoutMillis(),w.getFailedCommit().hasExpectedError()?OptionalInt.of(w.getFailedCommit().getExpectedError()):OptionalInt.empty());
            case ABANDON_TRANSACTION -> {
                var a=w.getAbandonTransaction(); if(!a.hasAttemptAbort()) throw new IllegalArgumentException("abort policy missing"); yield new AbandonTransaction(a.getActor(),a.getAttemptAbort(),a.getTimeoutMillis());
            }
            case READ_VALUES_WINDOW -> {
                var a=w.getReadValuesWindow(); var isolation=switch(a.getIsolation()) { case READ_ISOLATION_READ_UNCOMMITTED -> studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation.READ_UNCOMMITTED; case READ_ISOLATION_READ_COMMITTED -> studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation.READ_COMMITTED; default -> throw new IllegalArgumentException("missing read isolation"); };
                yield new ReadValuesWindow(a.getPartition(),isolation,a.getValuesList(),a.getDurationMillis(),java.util.Set.copyOf(a.getOptionalValuesList()),a.getLogWitness(),a.getTopic());
            }
            case STAGE_TRANSACTIONAL_OFFSET -> {var a=w.getStageTransactionalOffset();if(!a.hasOffset())throw new IllegalArgumentException("missing staged offset");yield new StageTransactionalOffset(a.getTransactionActor(),a.getGroupActor(),a.getOffset(),a.getTimeoutMillis());}
            case STABLE_OFFSET_FETCH -> {var a=w.getStableOffsetFetch();if(!a.hasPartitionError())throw new IllegalArgumentException("missing stable offset error");yield new StableOffsetFetch(a.getActor(),a.getPartitionError(),a.hasOffset()?java.util.OptionalLong.of(a.getOffset()):java.util.OptionalLong.empty(),a.getTimeoutMillis(),a.getRetryUnstable());}
            case PROTOCOL_PROBE_PAIR -> ProtocolProbeCodec.decode(w.getProtocolProbePair());
            case SCOPED_TOPIC_EXCHANGE -> {var x=w.getScopedTopicExchange();yield new ScopedTopicExchange(x.getActor(),x.getValuesMap(),x.getMetadataTimeoutMillis(),x.getTimeoutMillis());}
            case SHARE_COORDINATOR_LOOKUP -> {var x=w.getShareCoordinatorLookup();if(!x.hasKey())throw new IllegalArgumentException("missing share key");yield new ShareCoordinatorLookup(x.getActor(),StateQueryCodec.shareKey(x.getKey()),x.getTimeoutMillis());}
            case START_TRANSACTION_INIT -> new StartTransactionInit(w.getStartTransactionInit().getActor(),w.getStartTransactionInit().getTimeoutMillis());
            case AWAIT_TRANSACTION_INIT -> new AwaitTransactionInit(w.getAwaitTransactionInit().getActor(),ActionRefs.decode(w.getAwaitTransactionInit().getStart(),form),w.getAwaitTransactionInit().getRequireSuccess());
            case PROBE_SUPERSEDED_TRANSACTION -> new ProbeSupersededTransaction(w.getProbeSupersededTransaction().getActor(),w.getProbeSupersededTransaction().getPeerActor(),w.getProbeSupersededTransaction().getValue(),w.getProbeSupersededTransaction().getTimeoutMillis());
            case OFFSET_REQUEST -> {var a=w.getOffsetRequest();if(!a.hasErrorCode() || a.getModeValue()<1 || a.getModeValue()>4)throw new IllegalArgumentException("invalid offset request");yield new OffsetRequest(a.getActor(),a.getGroup(),OffsetMode.valueOf(a.getMode().name().substring("OFFSET_MODE_".length())),a.hasOffset()?OptionalLong.of(a.getOffset()):OptionalLong.empty(),a.getErrorCode(),ActionRefs.decodeOptional(a.hasStart(),a.getStart(),form),a.getTimeoutMillis());}
            case GROUP_EXCHANGE -> {
                var g=w.getGroupExchange(); if(!g.hasExpectedError() || g.getOperation()==RemoteProto.ClassicGroupOperation.CLASSIC_GROUP_OPERATION_UNSPECIFIED || g.getOperation()==RemoteProto.ClassicGroupOperation.UNRECOGNIZED) throw new IllegalArgumentException("missing group exchange expectation");
                yield new GroupExchange(g.getActor(),GroupOperation.valueOf(g.getOperation().name().substring("CLASSIC_GROUP_OPERATION_".length())),g.getExpectedError(),g.hasOffset()?java.util.OptionalLong.of(g.getOffset()):java.util.OptionalLong.empty(),g.getMemberless(),g.getTimeoutMillis(),g.getCoordinatorWitness());
            }
            case WIRE_THROTTLE_PROBE -> {var a=w.getWireThrottleProbe();yield new WireThrottleProbe(a.getActor(),ThrottleApi.valueOf(a.getApi().name().substring("THROTTLE_API_".length())),a.getPartition(),a.getVersion(),a.getValue(),a.hasExpectedMillis()?OptionalInt.of(a.getExpectedMillis()):OptionalInt.empty(),a.getTimeoutMillis());}
            case NATIVE_TIMED_PRODUCE -> {var a=w.getNativeTimedProduce();yield new NativeTimedProduce(a.getActor(),a.getPartition(),a.getValue(),a.getMinimumMillis(),a.hasMaximumExclusiveMillis()?OptionalInt.of(a.getMaximumExclusiveMillis()):OptionalInt.empty(),a.hasObservedThrottleMillis()?OptionalInt.of(a.getObservedThrottleMillis()):OptionalInt.empty(),a.getTimeoutMillis());}
            case WIRE_BATCH_PRODUCE -> {var a=w.getWireBatchProduce();if(!a.hasAcks() || a.getEntitiesList().stream().anyMatch(e->!e.hasPartition() || e.getErrorsCount()!=new java.util.HashSet<>(e.getErrorsList()).size()))throw new IllegalArgumentException("missing or duplicate batch Produce expectation");yield new WireBatchProduce(a.getActor(),a.getVersion(),a.getAcks(),a.getEntitiesList().stream().map(e->new ProduceEntity(new studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition(e.getPartition().getTopic(),e.getPartition().getPartition()),e.getValue(),java.util.Set.copyOf(e.getErrorsList()))).toList(),a.getTimeoutMillis());}
            case WIRE_CONNECT -> new WireConnect(w.getWireConnect().getActor(),w.getWireConnect().getPartition(),w.getWireConnect().getTimeoutMillis(),w.getWireConnect().getRouteTopic());
            case WIRE_PARTITION_READ -> {
                var a=w.getWirePartitionRead(); if(!a.hasCurrentEpoch() || !a.hasExpectedError()) throw new IllegalArgumentException("missing wire epoch/error");
                yield new WirePartitionRead(a.getActor(),a.getPartition(),switch(a.getOperation()) {
                    case PARTITION_READ_OPERATION_FETCH -> PartitionReadOperation.FETCH;
                    case PARTITION_READ_OPERATION_LIST_OFFSETS -> PartitionReadOperation.LIST_OFFSETS;
                    default -> throw new IllegalArgumentException("unknown partition read operation");
                },a.getVersion(),a.getCurrentEpoch(),a.getExpectedError(),a.getTimeoutMillis(),ActionRefs.decodeOptional(a.hasMetadata(),a.getMetadata(),form),a.getFetchOffset(),a.hasExpectedHighWatermark()?OptionalLong.of(a.getExpectedHighWatermark()):OptionalLong.empty(),a.getRequireRecords(),a.getRequiredToken(),TopicRef.fromWire(a.getTopic()));
            }
            case WIRE_PRODUCE -> {
                var p=w.getWireProduce();
                if(!p.hasExpectedError()) throw new IllegalArgumentException("wire Produce expected error must be explicit");
                yield new WireProduce(p.getActor(),p.getPartition(),p.getVersion(),p.getValue(),p.getExpectedError(),p.getTimeoutMillis(),TopicRef.fromWire(p.getTopic()));
            }
            case NO_COMMITTED_RECORDS -> new NoCommittedRecords(w.getNoCommittedRecords().getPartition(),w.getNoCommittedRecords().getDurationMillis(),TopicRef.fromWire(w.getNoCommittedRecords().getTopic()));
            case READ_TOPICS -> {
                var r=w.getReadTopics();
                var isolation=switch(r.getIsolation()) {
                    case READ_ISOLATION_READ_UNCOMMITTED -> studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation.READ_UNCOMMITTED;
                    case READ_ISOLATION_READ_COMMITTED -> studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation.READ_COMMITTED;
                    default -> throw new IllegalArgumentException("missing read isolation");
                };
                yield new ReadTopics(isolation,r.getTopicsList().stream().map(t->new TopicRead(t.getTopic(),t.getRecordsList().stream().map(x->new Catalogue.ExpectedRecord(x.getPartition(),x.getOffset(),x.hasKey()?x.getKey():null,x.getValue())).toList())).toList(),r.getTimeoutMillis());
            }
            case READBACK -> {
                var r=w.getReadback();
                var isolation=switch(r.getIsolation()) {
                    case READ_ISOLATION_READ_UNCOMMITTED -> studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation.READ_UNCOMMITTED;
                    case READ_ISOLATION_READ_COMMITTED -> studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation.READ_COMMITTED;
                    default -> throw new IllegalArgumentException("missing read isolation");
                };
                yield new Readback(isolation,r.getRecordsList().stream().map(x->new Catalogue.ExpectedRecord(x.getPartition(),x.getOffset(),x.hasKey()?x.getKey():null,x.getValue())).toList());
            }
            default -> throw new IllegalArgumentException("unknown actor action");
        };
    }
    public static CoordinatorKind coordinatorKind(RemoteProto.CoordinatorKind kind){return switch(kind){case COORDINATOR_KIND_GROUP->CoordinatorKind.GROUP;case COORDINATOR_KIND_TRANSACTION->CoordinatorKind.TRANSACTION;default->throw new IllegalArgumentException("missing coordinator namespace");};}
    public static CoordinatorRoute coordinatorRoute(RemoteProto.CoordinatorRoute route){return switch(route){case COORDINATOR_ROUTE_ADVERTISED->CoordinatorRoute.ADVERTISED;case COORDINATOR_ROUTE_OTHER->CoordinatorRoute.OTHER;default->throw new IllegalArgumentException("missing coordinator route");};}
    public static List<CoordinatorKey> coordinatorKeys(List<RemoteProto.CoordinatorKeyExpectation> keys){return keys.stream().map(k->{if(!k.hasExpectedError())throw new IllegalArgumentException("missing coordinator key error");return new CoordinatorKey(k.getKey(),k.getExpectedError());}).toList();}
    private static RemoteProto.ActorRecordInput record(ActorWorkload.Record r) {
        var b=RemoteProto.ActorRecordInput.newBuilder().setPartition(partition(r.partition())).setValue(r.value());
        if(r.key()!=null) b.setKey(r.key());
        return b.build();
    }
    private static ActorWorkload.Record record(RemoteProto.ActorRecordInput r) {
        return new ActorWorkload.Record(partition(r.getPartition()),r.getValue(),r.hasKey()?r.getKey():null);
    }
    private static List<ActorWorkload.Record> records(RemoteProto.ActorProduce p) {
        return p.getRecordsList().stream().map(r->record(r)).toList();
    }
    private static RemoteProto.ActorProduce produce(String actor,List<ActorWorkload.Record> records) {
        var b=RemoteProto.ActorProduce.newBuilder().setActor(actor);
        records.forEach(r->b.addRecords(record(r))); return b.build();
    }
    private static RemoteProto.ActorRef ref(String actor) { return RemoteProto.ActorRef.newBuilder().setActor(actor).build(); }
    private static RemoteProto.ActorWait waitFor(String actor,int millis) { return RemoteProto.ActorWait.newBuilder().setActor(actor).setTimeoutMillis(millis).build(); }
    private static RemoteProto.WorkloadPartition partition(Partition p) {
        var b=RemoteProto.WorkloadPartition.newBuilder();
        if(p instanceof Fixed f) b.setFixed(f.partition()); else if(p instanceof Bound bound) b.setBinding(bound.name()); else throw new IllegalArgumentException("unknown partition selector");
        return b.build();
    }
    private static Partition partition(RemoteProto.WorkloadPartition p) {
        return switch(p.getSelectorCase()) {
            case FIXED -> new Fixed(p.getFixed());
            case BINDING -> new Bound(p.getBinding());
            default -> throw new IllegalArgumentException("missing partition selector");
        };
    }
    /** New semantic fields cannot be silently ignored, including nested unknowns. */
    private static void rejectUnknown(com.google.protobuf.Message message) {
        if(!message.getUnknownFields().asMap().isEmpty()) throw new IllegalArgumentException("unknown actor workload fields");
        for(var entry:message.getAllFields().entrySet()) if(entry.getKey().getJavaType()==com.google.protobuf.Descriptors.FieldDescriptor.JavaType.MESSAGE) {
            if(entry.getKey().isRepeated()) for(var value:(List<?>)entry.getValue()) rejectUnknown((com.google.protobuf.Message)value);
            else rejectUnknown((com.google.protobuf.Message)entry.getValue());
        }
    }
}
