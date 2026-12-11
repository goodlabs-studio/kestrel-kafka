// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import studio.goodlabs.kafka.kestrel.definition.internal.StateQueryCodec;

import static studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.*;

import java.util.LinkedHashMap;
import java.util.Map;
import studio.goodlabs.kafka.kestrel.domain.assertion.ControlLaneReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.CoordinatorDiscoveryReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.NamedLogReadReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.NativeConsumerReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.ProducerOutcomeReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.ProtocolExchangeReport;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorReportContract;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload;

/**
 * The wire form of the typed completion a managed executor actually produced, for the terminal evidence path. It is a
 * representation of the one admitted claim, never a second validator or a verdict: the engine admitted the completion
 * before it got here. A receipt family this encoding does not carry is refused outright rather than approximated or dropped,
 * so an exported completion is always complete.
 */
final class ManagedCompletions {
    private ManagedCompletions() {}

    /**
     * Managed admission as the remote host applies it: the shared canonical preflight, then the host's own limit. A plan whose
     * completion this host cannot export is refused {@code Unsupported} at {@code PREFLIGHT}, before anything is provisioned,
     * rather than run to a completion the encoder would then refuse. The canonical receipt contract is not narrowed: Java
     * embedding still admits the wider vocabulary.
     */
    static java.util.Optional<studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome> admit(
            studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario definition,
            studio.goodlabs.kafka.kestrel.api.ExecutionTarget target, studio.goodlabs.kafka.kestrel.api.ActorExecutor executor) {
        var refusal = studio.goodlabs.kafka.kestrel.api.ManagedActorExecution.validate(definition, target, executor);
        if (refusal.isPresent()) return refusal;
        return hostRefusal(definition).map(studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome.class::cast);
    }

    /**
     * What only this host refuses of a plan the canonical contract admits: it cannot export the completion receipts of some actions,
     * so managed execution over the remote API is refused {@code Unsupported} at {@code PREFLIGHT}, before provisioning. A property of
     * the remote host (a divergence from the Java facade, which exports nothing), never of the plan; empty when it can export them all.
     */
    static java.util.Optional<studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome.Unsupported> hostRefusal(
            studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario definition) {
        var plan = definition.actorWorkload();
        if (plan.isEmpty()) return java.util.Optional.empty();
        var unexportable = plan.get().actions().stream().filter(action -> !exportable(action)).map(a -> a.getClass().getSimpleName()).distinct().sorted().toList();
        if (unexportable.isEmpty()) return java.util.Optional.empty();
        return java.util.Optional.of(new studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome.Unsupported(java.util.Set.of(),
                studio.goodlabs.kafka.kestrel.domain.outcome.UnsupportedStage.PREFLIGHT,
                "this host cannot export the completion receipts of " + unexportable + "; managed execution over the remote API is refused before provisioning"));
    }

    /** The actions whose receipts {@link #encode} carries completely, or that have none; every other action is refused. */
    static boolean exportable(ActorWorkload.Action action) {
        return action instanceof ActorWorkload.Open || action instanceof ActorWorkload.Close || action instanceof ActorWorkload.Checkpoint
                || action instanceof ActorWorkload.WireConnect
                // opening a client yields no receipt
                || action instanceof ActorWorkload.OpenDirectConsumer || action instanceof ActorWorkload.OpenDiscovery
                // ordinal-only in the canonical contract: no receipt is required of them beyond the completed ordinal
                || action instanceof ActorWorkload.Produce || action instanceof ActorWorkload.Metadata || action instanceof ActorWorkload.SeedRecord
                || action instanceof ActorWorkload.BeginTransaction || action instanceof ActorWorkload.EndTransaction
                || action instanceof ActorWorkload.WaitInterval
                || action instanceof ActorWorkload.AbandonTransaction
                // data reads carry a receipt of what the client read
                || studio.goodlabs.kafka.kestrel.domain.scenario.ActorReadAdmission.supports(action)
                // exact-wire requests carry a receipt of the response the client received
                || studio.goodlabs.kafka.kestrel.domain.scenario.ActorWireAdmission.supports(action)
                // receipts the encoder carries
                || action instanceof ActorWorkload.QueueProduce || action instanceof ActorWorkload.AwaitAcks || action instanceof ActorWorkload.NoAcks
                || action instanceof ActorWorkload.ProduceAttempt
                || action instanceof ActorWorkload.PollRecords || action instanceof ActorWorkload.NativeListOffset
                || action instanceof ActorWorkload.LookupCoordinator || action instanceof ActorWorkload.StartTransactionInit || action instanceof ActorWorkload.AwaitTransactionInit || action instanceof ActorWorkload.ProbeSupersededTransaction || action instanceof ActorWorkload.ObserveProducerIdentity || action instanceof ActorWorkload.ResolveTransaction || action instanceof ActorWorkload.SettleTransaction || action instanceof ActorWorkload.RecoverTransaction || action instanceof ActorWorkload.StageTransactionalOffset || action instanceof ActorWorkload.StableOffsetFetch || action instanceof ActorWorkload.BatchOffsetFetch || action instanceof ActorWorkload.InitAtCoordinator || action instanceof ActorWorkload.BindGroupCoordinator
                // group-member control-lane snapshots, a refused commit, exact Metadata and native administration
                || action instanceof ActorWorkload.AwaitAssignment || action instanceof ActorWorkload.AwaitValues
                || action instanceof ActorWorkload.BindPartition || action instanceof ActorWorkload.CheckRevocations
                || action instanceof ActorWorkload.FailedCommit || action instanceof ActorWorkload.CommitConsumed
                || action instanceof ActorWorkload.CheckConsumerErrors
                || action instanceof ActorWorkload.ProcessOne || action instanceof ActorWorkload.ShareCoordinatorLookup || action instanceof ActorWorkload.ProtocolProbePair
                || action instanceof ActorWorkload.OpenRawProducer || action instanceof ActorWorkload.StartRawProduce
                || action instanceof ActorWorkload.AwaitRawProduce || action instanceof ActorWorkload.CheckRawConnection
                || action instanceof ActorWorkload.OpenGroupConsumer || action instanceof ActorWorkload.CommitRecord
                || action instanceof ActorWorkload.CaptureLeaderEpoch || action instanceof ActorWorkload.EpochEndOffset || action instanceof ActorWorkload.MetadataPipeline || action instanceof ActorWorkload.MemberRequest || action instanceof ActorWorkload.AwaitMemberRequest
                || action instanceof ActorWorkload.WireMetadata m && !m.retryFreshTransport()
                || action instanceof ActorWorkload.TopicAdmin t && t.route() == ActorWorkload.AdminRoute.NATIVE
                || action instanceof ActorWorkload.CreateTopics || action instanceof ActorWorkload.EstablishRouting
                || action instanceof ActorWorkload.WireInitProducerId || action instanceof ActorWorkload.WireBatchProduce || action instanceof ActorWorkload.WireAcksProduce
                // name-addressed Fetch and ListOffsets carry no receipt; Fetch v13 and later is topic-ID addressed
                || action instanceof ActorWorkload.WirePartitionRead r && r.version() < 13;
    }

    static ActorCompletionReport encode(ActorWorkload plan, ActorReportContract.Completion completion) {
        var report = ActorCompletionReport.newBuilder().addAllCompletedActions(completion.completedActions());
        Map<String, ActorObservation.Builder> actors = new LinkedHashMap<>();
        for (var id : completion.actors()) actors.put(id, ActorObservation.newBuilder().setActor(id));
        for (var claim : completion.reports()) {
            if (claim instanceof ControlLaneReport control) {
                for (var receipt : control.receipts()) report.addControlReceipts(control(receipt));
            } else if (claim instanceof ProducerOutcomeReport outcomes) {
                for (var receipt : outcomes.receipts()) {
                    if (receipt instanceof ProducerOutcomeReport.FailedCommit refused) {
                        var wire = ActorFailedCommitObservation.newBuilder().setActionOrdinal(refused.ordinal()).setError(refused.error())
                                .setReturnedBeforeDeadline(refused.returnedBeforeDeadline());
                        refused.kafkaCode().ifPresent(wire::setKafkaErrorCode);
                        actor(actors, refused.actor()).addFailedCommits(wire);
                        continue;
                    }
                    if (receipt instanceof ProducerOutcomeReport.StagedOffset staged) {
                        actor(actors, staged.actor()).addStagedOffsets(ActorStagedOffsetObservation.newBuilder().setActionOrdinal(staged.ordinal())
                                .setGroupActor(staged.groupActor()).setProducerId(staged.producerId()).setProducerEpoch(staged.producerEpoch())
                                .setAddOffsetsError(staged.addOffsetsError()).setTxnOffsetCommitError(staged.txnOffsetCommitError()));
                        continue;
                    }
                    if (receipt instanceof ProducerOutcomeReport.StableOffset stable) {
                        var wire = ActorStableOffsetObservation.newBuilder().setActionOrdinal(stable.ordinal()).setTopError(stable.topError())
                                .setPartitionError(stable.partitionError()).setAttempts(stable.attempts());
                        stable.offset().ifPresent(wire::setOffset);
                        actor(actors, stable.actor()).addStableOffsets(wire);
                        continue;
                    }
                    if (!(receipt instanceof ProducerOutcomeReport.Attempt attempt)) throw unsupported(receipt);
                    var wire = ActorProduceAttemptObservation.newBuilder().setActionOrdinal(attempt.ordinal()).setTopic(attempt.topic())
                            .setPartition(attempt.partition()).setSucceeded(attempt.succeeded()).setError(attempt.error())
                            .setNativeCallback(attempt.nativeCallback());
                    attempt.kafkaCode().ifPresent(wire::setKafkaErrorCode);
                    actor(actors, attempt.actor()).addProduceAttempts(wire);
                }
            } else if (claim instanceof NativeConsumerReport consumer) {
                for (var receipt : consumer.receipts()) {
                    if (receipt instanceof NativeConsumerReport.Poll poll) {
                        var wire = ActorNativePollObservation.newBuilder().setActionOrdinal(poll.ordinal()).addAllErrors(poll.errors())
                                .addAllKafkaErrorCodes(poll.kafkaCodes());
                        for (var r : poll.records()) wire.addRecords(ActorRecordObservation.newBuilder().setPartition(r.partition())
                                .setOffset(r.offset()).setValue(r.value()));
                        actor(actors, poll.actor()).addNativePolls(wire);
                    } else if (receipt instanceof NativeConsumerReport.ListOffset list) {
                        actor(actors, list.actor()).addNativeListOffsets(ActorListOffsetObservation.newBuilder()
                                .setActionOrdinal(list.ordinal()).setPartition(list.partition()).setOffset(list.offset()));
                    } else if (receipt instanceof NativeConsumerReport.Commit commit) {
                        actor(actors, commit.actor()).addCompletedNativeCommits(commit.ordinal());
                    } else if (receipt instanceof NativeConsumerReport.SelectedCommit selected) {
                        actor(actors, selected.actor()).addCommittedRecords(ActorCommittedRecordObservation.newBuilder()
                                .setActionOrdinal(selected.ordinal()).setPartition(selected.partition()).setOffset(selected.offset()));
                    } else if (receipt instanceof NativeConsumerReport.Errors errors) {
                        var wire = ActorConsumerErrorObservation.newBuilder().setActionOrdinal(errors.ordinal());
                        for (var e : errors.errors()) {
                            var error = ActorConsumerError.newBuilder().setMessage(e.message());
                            e.kafkaCode().ifPresent(error::setKafkaCode);
                            e.retriable().ifPresent(error::setRetriable);
                            wire.addErrors(error);
                        }
                        actor(actors, errors.actor()).addConsumerErrors(wire);
                    } else throw unsupported(receipt);
                }
                // The terminal observation the typed error receipts must agree with, by actor.
                consumer.terminalErrors().forEach((id, messages) -> actor(actors, id).addAllErrors(messages));
            } else if (claim instanceof ProtocolExchangeReport exchanges) {
                for (var receipt : exchanges.receipts()) {
                    if (receipt instanceof ProtocolExchangeReport.Metadata metadata) {
                        var wire = ActorWireMetadataObservation.newBuilder().setActionOrdinal(metadata.ordinal()).setTopic(metadata.topic())
                                .setTopicError(metadata.error()).addAllBrokers(metadata.brokers()).setTopicId(metadata.topicId());
                        metadata.transportAttempts().ifPresent(wire::setTransportAttempts);
                        for (var p : metadata.partitions()) wire.addPartitions(MetadataPartitionObservation.newBuilder().setPartition(p.partition())
                                .setErrorCode(p.error()).setLeader(p.leader()).addAllReplicas(p.replicas()).addAllOfflineReplicas(p.offlineReplicas()));
                        actor(actors, metadata.actor()).addWireMetadata(wire);
                    } else if (receipt instanceof ProtocolExchangeReport.InitIdentity identity) {
                        actor(actors, identity.actor()).addProducerIdentities(ActorProducerIdentity.newBuilder().setProducerId(identity.producerId())
                                .setProducerEpoch(identity.producerEpoch()).setVersion(identity.version()));
                    } else if (receipt instanceof ProtocolExchangeReport.Pipeline pipeline) {
                        var wire = studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActorMetadataPipelineObservation.newBuilder()
                                .setActionOrdinal(pipeline.ordinal()).addAllSentCorrelations(pipeline.sent());
                        for (var r : pipeline.responses()) wire.addResponses(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.PipelineResponse.newBuilder()
                                .setCorrelation(r.correlation()).setTopic(r.topic()));
                        pipeline.quiet().ifPresent(wire::setQuiet);
                        actor(actors, pipeline.actor()).addMetadataPipelines(wire);
                    } else if (receipt instanceof ProtocolExchangeReport.Admin admin) {
                        if (admin.route() != ProtocolExchangeReport.Route.NATIVE) throw unsupported(receipt);
                        var wire = ActorTopicAdminObservation.newBuilder().setActionOrdinal(admin.ordinal());
                        for (var v : admin.verdicts()) {
                            var verdict = ActorTopicVerdict.newBuilder().setTopic(v.topic()).setErrorCode(v.error());
                            v.configValue().ifPresent(verdict::setConfigValue);
                            wire.addVerdicts(verdict);
                        }
                        admin.version().ifPresent(wire::setWireVersion);
                        actor(actors, admin.actor()).addTopicAdminObservations(wire);
                    } else throw unsupported(receipt);
                }
            } else if (claim instanceof studio.goodlabs.kafka.kestrel.domain.assertion.LeaderEpochReport epochs) {
                for (var c : epochs.captures()) actor(actors, c.actor()).addLeaderEpochs(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActorLeaderEpochCapture.newBuilder()
                        .setActionOrdinal(c.ordinal()).setPartition(c.partition()).setBroker(c.broker()).setEpoch(c.epoch()).setTopicId(c.topicId()));
                for (var q : epochs.queries()) actor(actors, q.actor()).addEpochEndOffsets(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActorEpochEndOffsetObservation.newBuilder()
                        .setActionOrdinal(q.ordinal()).setCurrentEpoch(q.currentEpoch()).setRequestedEpoch(q.requestedEpoch())
                        .setSelected(epochResult(q.selected())).setDirect(epochResult(q.direct())));
            } else if (claim instanceof studio.goodlabs.kafka.kestrel.domain.assertion.OutstandingRequestReport outstanding) {
                for (var raw : outstanding.raw()) {
                    var wire = ActorRawProduceReceipt.newBuilder().setStartOrdinal(raw.ordinal()).setPeerClosed(raw.peerClosed())
                            .setDisconnectsBefore(raw.before()).setDisconnectsObserved(raw.observed()).setDisconnectsAfter(raw.after())
                            .setElapsedMillis(raw.elapsedMillis());
                    raw.responseError().ifPresent(wire::setResponseError);
                    actor(actors, raw.actor()).addRawProduceReceipts(wire);
                }
                for (var member : outstanding.members()) {
                    var wire = ActorMemberReceipt.newBuilder().setStartOrdinal(member.ordinal()).setMember(member.member()).setErrorCode(member.error())
                            .setJoinedMember(member.joinedMember());
                    member.generation().ifPresent(wire::setGeneration);
                    member.joinedGeneration().ifPresent(wire::setJoinedGeneration);
                    actor(actors, member.actor()).addMemberReceipts(wire);
                }
            } else if (claim instanceof studio.goodlabs.kafka.kestrel.domain.assertion.WireAcksReport acks) {
                for (var receipt : acks.receipts()) {
                    var wire = ActorWireAcksObservation.newBuilder().setActionOrdinal(receipt.ordinal()).setSent(receipt.sent()).setTransport(receipt.transport());
                    receipt.error().ifPresent(wire::setErrorCode);
                    actor(actors, receipt.actor()).addWireAcks(wire);
                }
            } else if (claim instanceof studio.goodlabs.kafka.kestrel.domain.assertion.OverlappingInitReport overlap) {
                for (var i : overlap.inits()) {
                    var wire = ActorTransactionInitReceipt.newBuilder().setActionOrdinal(i.ordinal()).setStartOrdinal(i.startOrdinal()).setErrorCode(i.error());
                    i.producerId().ifPresent(wire::setProducerId);
                    i.epoch().ifPresent(wire::setEpoch);
                    actor(actors, i.actor()).addTransactionInitReceipts(wire);
                }
                for (var p : overlap.probes()) actor(actors, p.actor()).addSupersededTransactionReceipts(ActorSupersededTransactionReceipt.newBuilder()
                        .setActionOrdinal(p.ordinal()).addAllCodes(p.codes()));
            } else if (claim instanceof studio.goodlabs.kafka.kestrel.domain.assertion.NativeProducerIdentityReport identities) {
                for (var o : identities.observations()) actor(actors, o.actor()).addNativeProducerIdentities(NativeProducerIdentityObservation.newBuilder()
                        .setActionOrdinal(o.actionOrdinal()).setProducerId(o.producerId()).setProducerEpoch(o.producerEpoch()));
            } else if (claim instanceof studio.goodlabs.kafka.kestrel.domain.assertion.TransactionResolutionReport resolution) {
                for (var r : resolution.resolutions()) actor(actors, r.actor()).addTransactionResolutions(ActorTransactionResolutionObservation.newBuilder()
                        .setActionOrdinal(r.ordinal()).setProduced(r.produced()).setProduceError(r.produceError()).setCommitAttempted(r.commitAttempted())
                        .setCommitted(r.committed()).setCommitError(r.commitError()).setAbortAttempted(r.abortAttempted()).setAbortError(r.abortError())
                        .setSettlementOrdinal(r.settlementOrdinal()));
                for (var r : resolution.recoveries()) actor(actors, r.actor()).addTransactionRecoveries(ActorTransactionRecoveryObservation.newBuilder()
                        .setActionOrdinal(r.ordinal()).setPriorOrdinal(r.priorOrdinal()).setSkipped(r.skipped()).setCommitted(r.committed()));
            } else if (claim instanceof studio.goodlabs.kafka.kestrel.domain.assertion.BatchOffsetFetchReport batchOffsets) {
                for (var receipt : batchOffsets.receipts()) {
                    var wire = ActorBatchOffsetObservation.newBuilder().setActionOrdinal(receipt.ordinal());
                    for (var g : receipt.groups()) {
                        var result = GroupOffsetResult.newBuilder().setGroup(g.group()).setErrorCode(g.error());
                        g.offset().ifPresent(result::setOffset);
                        wire.addGroups(result);
                    }
                    actor(actors, receipt.actor()).addBatchOffsets(wire);
                }
            } else if (claim instanceof studio.goodlabs.kafka.kestrel.domain.assertion.BatchProduceReport batch) {
                for (var receipt : batch.receipts()) {
                    var wire = ActorBatchProduceObservation.newBuilder().setActionOrdinal(receipt.ordinal());
                    receipt.errors().forEach((tp, error) -> wire.addEntities(ProduceEntityObservation.newBuilder()
                            .setPartition(TopicPartitionRef.newBuilder().setTopic(tp.topic()).setPartition(tp.partition())).setErrorCode(error)));
                    actor(actors, receipt.actor()).addBatchProduces(wire);
                }
            } else if (claim instanceof NamedLogReadReport reads) {
                for (var read : reads.reads()) report.addLogs(ActorLogObservation.newBuilder().setWitness(read.witness()).addAllValues(read.values()));
            } else if (claim instanceof studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadReport reads) {
                for (var read : reads.reads()) report.addReads(ActorReadReports.encode(read));
            } else if (claim instanceof studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireReport wires) {
                for (var response : wires.responses()) report.addWireResponses(ActorWireReports.encode(response));
            } else if (claim instanceof CoordinatorDiscoveryReport coordinators) {
                for (var init : coordinators.inits()) actor(actors, init.actor()).addCoordinatorInits(ActorCoordinatorInitObservation.newBuilder()
                        .setActionOrdinal(init.ordinal()).setLookupOrdinal(init.lookupOrdinal()).setKey(init.key()).setNode(init.node())
                        .setErrorCode(init.error()).setEndpoint(init.endpoint()));
                for (var binding : coordinators.groupBindings()) actor(actors, binding.actor()).addGroupBindings(ActorGroupBindingObservation.newBuilder()
                        .setActionOrdinal(binding.ordinal()).setLookupActor(binding.lookupActor()).setLookupOrdinal(binding.lookupOrdinal())
                        .setGroup(binding.group()).setNode(binding.node()).setEndpoint(binding.endpoint()));
                for (var lookup : coordinators.lookups()) {
                    var wire = ActorCoordinatorLookupObservation.newBuilder().setActionOrdinal(lookup.ordinal())
                            .setKind(lookup.kind() == studio.goodlabs.kafka.kestrel.domain.kafka.CoordinatorKind.GROUP
                                    ? CoordinatorKind.COORDINATOR_KIND_GROUP : CoordinatorKind.COORDINATOR_KIND_TRANSACTION)
                            .setVersion(lookup.version()).setAttempts(lookup.attempts()).addAllPrecedingErrors(lookup.precedingErrors());
                    for (var key : lookup.keys()) wire.addKeys(CoordinatorKeyObservation.newBuilder().setKey(key.key())
                            .setErrorCode(key.error()).setNode(key.node()).setEndpoint(key.endpoint()));
                    actor(actors, lookup.actor()).addCoordinatorLookups(wire);
                }
            } else if (claim instanceof studio.goodlabs.kafka.kestrel.domain.assertion.ShareCoordinatorReport shares) {
                for (var r : shares.receipts()) actor(actors, r.actor()).addShareCoordinatorReceipts(ActorShareCoordinatorReceipt.newBuilder()
                        .setActionOrdinal(r.ordinal()).setKey(StateQueryCodec.shareKey(r.key())).setTopicId(r.topicId())
                        .setShare(coordinatorKey(r.share())).setGroup(coordinatorKey(r.group())));
            } else if (claim instanceof studio.goodlabs.kafka.kestrel.domain.assertion.ProtocolProbeReport probes) {
                for (var r : probes.receipts()) actor(actors, r.actor()).addProtocolProbeReceipts(ProtocolProbeReports.encodeReceipt(r));
            } else throw unsupported(claim);
        }
        actors.values().forEach(report::addActors);
        return report.build();
    }

    private static ActorObservation.Builder actor(Map<String, ActorObservation.Builder> actors, String id) {
        var found = actors.get(id);
        if (found == null) throw new IllegalStateException("a receipt names an actor the plan does not declare: " + id);
        return found;
    }

    private static ActorControlReceipt.Builder control(ControlLaneReport.Receipt receipt) {
        if (receipt instanceof ControlLaneReport.Acknowledged ack) {
            var wire = ActorQueuedCallbacks.newBuilder().setActor(ack.actor());
            for (var c : ack.callbacks()) wire.addCallbacks(ActorControlAck.newBuilder().setPartition(c.partition()).setOffset(c.offset())
                    .setValue(c.value()).setError(c.error()));
            return ActorControlReceipt.newBuilder().setActionOrdinal(ack.ordinal()).setAcknowledged(wire);
        }
        if (receipt instanceof ControlLaneReport.Quiet quiet) {
            return ActorControlReceipt.newBuilder().setActionOrdinal(quiet.ordinal()).setQuiet(ActorQuietCallbacks.newBuilder()
                    .setActor(quiet.actor()).setElapsedNanos(quiet.elapsedNanos()).setCompletions(quiet.completions()));
        }
        if (receipt instanceof ControlLaneReport.Assignment assignment) {
            var wire = ActorAssignmentSnapshot.newBuilder();
            for (var m : assignment.members()) wire.addMembers(ActorAssignedMember.newBuilder().setActor(m.actor()).addAllPartitions(m.partitions()));
            return ActorControlReceipt.newBuilder().setActionOrdinal(assignment.ordinal()).setAssignment(wire);
        }
        if (receipt instanceof ControlLaneReport.PartitionBinding binding) {
            return ActorControlReceipt.newBuilder().setActionOrdinal(binding.ordinal()).setPartitionBinding(ActorPartitionBindingSnapshot.newBuilder()
                    .setActor(binding.actor()).setName(binding.name()).addAllOwned(binding.owned()));
        }
        if (receipt instanceof ControlLaneReport.Values values) {
            return ActorControlReceipt.newBuilder().setActionOrdinal(values.ordinal()).setValues(ActorValuesSnapshot.newBuilder()
                    .setActor(values.actor()).addAllValues(values.values()).addAllErrors(values.errors()));
        }
        if (receipt instanceof ControlLaneReport.Processed p) {
            return ActorControlReceipt.newBuilder().setActionOrdinal(p.ordinal()).setProcessed(ActorProcessedRecord.newBuilder()
                    .setActor(p.actor()).setInputTopic(p.inputTopic()).setInput(processedPosition(p.inputPartition(), p.inputOffset(), p.input()))
                    .setOutputTopic(p.outputTopic()).setOutput(processedPosition(p.outputPartition(), p.outputOffset(), p.output())));
        }
        if (receipt instanceof ControlLaneReport.Revocations revocations) {
            var wire = ActorRevocationSnapshot.newBuilder().setActor(revocations.actor());
            for (var event : revocations.events()) wire.addEvents(ActorRevocationObservation.newBuilder().addAllPartitions(event));
            return ActorControlReceipt.newBuilder().setActionOrdinal(revocations.ordinal()).setRevocations(wire);
        }
        throw unsupported(receipt);
    }

    private static CoordinatorKeyObservation.Builder coordinatorKey(CoordinatorDiscoveryReport.Key key) {
        return CoordinatorKeyObservation.newBuilder().setKey(key.key()).setErrorCode(key.error()).setNode(key.node()).setEndpoint(key.endpoint());
    }

    private static ActorProcessedPosition processedPosition(int partition, long offset, String value) {
        return ActorProcessedPosition.newBuilder().setPartition(partition).setOffset(offset).setValue(value).build();
    }

    private static studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.EpochEndOffsetResult epochResult(studio.goodlabs.kafka.kestrel.domain.assertion.LeaderEpochReport.Result r) {
        return studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.EpochEndOffsetResult.newBuilder().setErrorCode(r.error()).setEpoch(r.epoch()).setEndOffset(r.endOffset()).build();
    }

    private static IllegalStateException unsupported(Object claim) {
        return new IllegalStateException("the typed completion contains a receipt this host cannot export: " + claim.getClass().getSimpleName());
    }
}
