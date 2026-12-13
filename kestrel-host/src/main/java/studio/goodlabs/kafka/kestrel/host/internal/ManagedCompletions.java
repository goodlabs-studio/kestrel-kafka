// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import studio.goodlabs.kafka.kestrel.definition.internal.ActionRefs;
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
     * Managed admission as the remote host applies it: the shared canonical preflight. Every receipt family has a wire form here, so the host
     * refuses no plan for the completion it would have to export.
     */
    static java.util.Optional<studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome> admit(
            studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario definition,
            studio.goodlabs.kafka.kestrel.api.ExecutionTarget target, studio.goodlabs.kafka.kestrel.api.OperationBinding executor) {
        return studio.goodlabs.kafka.kestrel.api.ManagedActorExecution.validate(definition, target, executor);
    }

    static ActorCompletionReport encode(ActorWorkload plan, ActorReportContract.Completion completion) {
        var form = ActionRefs.formOf(plan.actions());
        var report = ActorCompletionReport.newBuilder().addAllCompleted(completion.completedActions().stream().map(id -> ActionRefs.encode(id, form)).toList());
        Map<String, ActorObservation.Builder> actors = new LinkedHashMap<>();
        for (var id : completion.actors()) actors.put(id, ActorObservation.newBuilder().setActor(id));
        for (var claim : completion.reports()) {
            if (claim instanceof ControlLaneReport control) {
                for (var receipt : control.receipts()) report.addControlReceipts(control(receipt, form));
            } else if (claim instanceof ProducerOutcomeReport outcomes) {
                for (var receipt : outcomes.receipts()) {
                    if (receipt instanceof ProducerOutcomeReport.CommitAttempt refused) {
                        var wire = ActorCommitAttemptObservation.newBuilder().setAction(ActionRefs.encode(refused.action(), form)).setError(refused.error())
                                .setReturnedBeforeDeadline(refused.returnedBeforeDeadline());
                        refused.kafkaCode().ifPresent(wire::setKafkaErrorCode);
                        actor(actors, refused.actor()).addCommitAttempts(wire);
                        continue;
                    }
                    if (receipt instanceof ProducerOutcomeReport.StagedOffset staged) {
                        actor(actors, staged.actor()).addStagedOffsets(ActorStagedOffsetObservation.newBuilder().setAction(ActionRefs.encode(staged.action(), form))
                                .setGroupActor(staged.groupActor()).setProducerId(staged.producerId()).setProducerEpoch(staged.producerEpoch())
                                .setAddOffsetsError(staged.addOffsetsError()).setTxnOffsetCommitError(staged.txnOffsetCommitError()));
                        continue;
                    }
                    if (receipt instanceof ProducerOutcomeReport.StableOffset stable) {
                        var wire = ActorStableOffsetObservation.newBuilder().setAction(ActionRefs.encode(stable.action(), form)).setTopError(stable.topError())
                                .setPartitionError(stable.partitionError()).setAttempts(stable.attempts());
                        stable.offset().ifPresent(wire::setOffset);
                        actor(actors, stable.actor()).addStableOffsets(wire);
                        continue;
                    }
                    if (!(receipt instanceof ProducerOutcomeReport.Attempt attempt)) throw unsupported(receipt);
                    var wire = ActorProduceAttemptObservation.newBuilder().setAction(ActionRefs.encode(attempt.action(), form)).setTopic(attempt.topic())
                            .setPartition(attempt.partition()).setSucceeded(attempt.succeeded()).setError(attempt.error())
                            .setNativeCallback(attempt.nativeCallback());
                    attempt.kafkaCode().ifPresent(wire::setKafkaErrorCode);
                    actor(actors, attempt.actor()).addProduceAttempts(wire);
                }
            } else if (claim instanceof NativeConsumerReport consumer) {
                for (var receipt : consumer.receipts()) {
                    if (receipt instanceof NativeConsumerReport.Poll poll) {
                        var wire = ActorNativePollObservation.newBuilder().setAction(ActionRefs.encode(poll.action(), form)).addAllErrors(poll.errors())
                                .addAllKafkaErrorCodes(poll.kafkaCodes());
                        for (var r : poll.records()) wire.addRecords(ActorRecordObservation.newBuilder().setPartition(r.partition())
                                .setOffset(r.offset()).setValue(r.value()));
                        actor(actors, poll.actor()).addNativePolls(wire);
                    } else if (receipt instanceof NativeConsumerReport.ListOffset list) {
                        actor(actors, list.actor()).addNativeListOffsets(ActorListOffsetObservation.newBuilder()
                                .setAction(ActionRefs.encode(list.action(), form)).setPartition(list.partition()).setOffset(list.offset()));
                    } else if (receipt instanceof NativeConsumerReport.Commit commit) {
                        actor(actors, commit.actor()).addCompletedCommit(ActionRefs.encode(commit.action(), form));
                    } else if (receipt instanceof NativeConsumerReport.SelectedCommit selected) {
                        actor(actors, selected.actor()).addCommittedRecords(ActorCommittedRecordObservation.newBuilder()
                                .setAction(ActionRefs.encode(selected.action(), form)).setPartition(selected.partition()).setOffset(selected.offset()));
                    } else if (receipt instanceof NativeConsumerReport.Errors errors) {
                        var wire = ActorConsumerErrorObservation.newBuilder().setAction(ActionRefs.encode(errors.action(), form));
                        for (var e : errors.errors()) {
                            var error = ActorConsumerError.newBuilder().setMessage(e.message());
                            e.kafkaCode().ifPresent(error::setKafkaCode);
                            e.retriable().ifPresent(error::setRetriable);
                            wire.addErrors(error);
                        }
                        actor(actors, errors.actor()).addConsumerErrors(wire);
                    } else if (receipt instanceof NativeConsumerReport.TopicPoll poll) {
                        var wire = ActorTopicPollObservation.newBuilder().setAction(ActionRefs.encode(poll.action(), form)).addAllErrors(poll.errors());
                        for (var r : poll.records()) wire.addRecords(TopicOffsetValue.newBuilder().setTopic(r.topic()).setPartition(r.partition()).setOffset(r.offset()).setValue(r.value()));
                        actor(actors, poll.actor()).addTopicPolls(wire);
                    } else if (receipt instanceof NativeConsumerReport.Window window) {
                        actor(actors, window.actor()).addPollWindows(ActorPollWindowObservation.newBuilder().setStart(ActionRefs.encode(window.start(), form))
                                .setJoin(ActionRefs.encode(window.action(), form)).setElapsedMillis(window.elapsedMillis()).setPolls(window.polls()));
                    } else if (receipt instanceof NativeConsumerReport.FetchStart start) {
                        actor(actors, start.actor()).addFetchStarts(ActorFetchStartObservation.newBuilder().setAction(ActionRefs.encode(start.action(), form))
                                .setWritten(start.written()).setPollCalls(start.pollCalls()));
                    } else if (receipt instanceof NativeConsumerReport.Reset reset) {
                        actor(actors, reset.actor()).addResetPolls(ActorResetPollObservation.newBuilder().setAction(ActionRefs.encode(reset.action(), form))
                                .setSocketsReset(reset.socketsReset()).setPollPending(reset.pollPending()).setJoined(reset.joined()));
                    } else if (receipt instanceof NativeConsumerReport.Discovery discovery) {
                        var wire = ActorDiscoveryObservation.newBuilder().setAction(ActionRefs.encode(discovery.action(), form)).setMetadataReads(discovery.metadataReads());
                        discovery.pendingProduce().ifPresent(wire::setPendingProduce);
                        actor(actors, discovery.actor()).addDiscovery(wire);
                    } else throw unsupported(receipt);
                }
            } else if (claim instanceof ProtocolExchangeReport exchanges) {
                for (var receipt : exchanges.receipts()) {
                    if (receipt instanceof ProtocolExchangeReport.Metadata metadata) {
                        var wire = ActorWireMetadataObservation.newBuilder().setAction(ActionRefs.encode(metadata.action(), form)).setTopic(metadata.topic())
                                .setTopicError(metadata.error()).addAllBrokers(metadata.brokers()).setTopicId(metadata.topicId());
                        metadata.transportAttempts().ifPresent(wire::setTransportAttempts);
                        for (var p : metadata.partitions()) wire.addPartitions(MetadataPartitionObservation.newBuilder().setPartition(p.partition())
                                .setErrorCode(p.error()).setLeader(p.leader()).addAllReplicas(p.replicas()).addAllOfflineReplicas(p.offlineReplicas()));
                        actor(actors, metadata.actor()).addWireMetadata(wire);
                    } else if (receipt instanceof ProtocolExchangeReport.InitIdentity identity) {
                        actor(actors, identity.actor()).addProducerIdentities(ActorProducerIdentity.newBuilder().setProducerId(identity.producerId())
                                .setProducerEpoch(identity.producerEpoch()).setVersion(identity.version()).setAction(ActionRefs.encode(identity.action(), form)));
                    } else if (receipt instanceof ProtocolExchangeReport.Pipeline pipeline) {
                        var wire = studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActorMetadataPipelineObservation.newBuilder()
                                .setAction(ActionRefs.encode(pipeline.action(), form)).addAllSentCorrelations(pipeline.sent());
                        for (var r : pipeline.responses()) wire.addResponses(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.PipelineResponse.newBuilder()
                                .setCorrelation(r.correlation()).setTopic(r.topic()));
                        pipeline.quiet().ifPresent(wire::setQuiet);
                        actor(actors, pipeline.actor()).addMetadataPipelines(wire);
                    } else if (receipt instanceof ProtocolExchangeReport.Admin admin) {
                        var wire = ActorTopicAdminObservation.newBuilder().setAction(ActionRefs.encode(admin.action(), form)).setRoute(switch (admin.route()) {
                            case NATIVE -> AdminRoute.ADMIN_ROUTE_UNSPECIFIED;
                            case CONTROLLER -> AdminRoute.ADMIN_ROUTE_CONTROLLER;
                            case DIRECT_CONTROLLER -> AdminRoute.ADMIN_ROUTE_DIRECT_CONTROLLER;
                        });
                        for (var v : admin.verdicts()) {
                            var verdict = ActorTopicVerdict.newBuilder().setTopic(v.topic()).setErrorCode(v.error());
                            v.configValue().ifPresent(verdict::setConfigValue);
                            wire.addVerdicts(verdict);
                        }
                        admin.version().ifPresent(wire::setWireVersion);
                        actor(actors, admin.actor()).addTopicAdminObservations(wire);
                    } else if (receipt instanceof ProtocolExchangeReport.Throttle throttle) {
                        actor(actors, throttle.actor()).addThrottleProbes(ActorThrottleObservation.newBuilder().setAction(ActionRefs.encode(throttle.action(), form)).setMillis(throttle.millis()));
                    } else if (receipt instanceof ProtocolExchangeReport.TimedProduce timed) {
                        actor(actors, timed.actor()).addTimedProduces(ActorTimedProduceObservation.newBuilder().setAction(ActionRefs.encode(timed.action(), form))
                                .setElapsedNanos(timed.elapsedNanos()).setOffset(timed.offset()).addAllObservedThrottles(timed.observedThrottles()));
                    } else throw unsupported(receipt);
                }
            } else if (claim instanceof studio.goodlabs.kafka.kestrel.domain.assertion.LeaderEpochReport epochs) {
                for (var c : epochs.captures()) actor(actors, c.actor()).addLeaderEpochs(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActorLeaderEpochCapture.newBuilder()
                        .setAction(ActionRefs.encode(c.action(), form)).setPartition(c.partition()).setBroker(c.broker()).setEpoch(c.epoch()).setTopicId(c.topicId()));
                for (var q : epochs.queries()) actor(actors, q.actor()).addEpochEndOffsets(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActorEpochEndOffsetObservation.newBuilder()
                        .setAction(ActionRefs.encode(q.action(), form)).setCurrentEpoch(q.currentEpoch()).setRequestedEpoch(q.requestedEpoch())
                        .setSelected(epochResult(q.selected())).setDirect(epochResult(q.direct())));
            } else if (claim instanceof studio.goodlabs.kafka.kestrel.domain.assertion.OutstandingRequestReport outstanding) {
                for (var raw : outstanding.raw()) {
                    var wire = ActorRawProduceReceipt.newBuilder().setStart(ActionRefs.encode(raw.action(), form)).setPeerClosed(raw.peerClosed())
                            .setDisconnectsBefore(raw.before()).setDisconnectsObserved(raw.observed()).setDisconnectsAfter(raw.after())
                            .setElapsedMillis(raw.elapsedMillis());
                    raw.responseError().ifPresent(wire::setResponseError);
                    actor(actors, raw.actor()).addRawProduceReceipts(wire);
                }
                for (var member : outstanding.members()) {
                    var wire = ActorMemberReceipt.newBuilder().setStart(ActionRefs.encode(member.action(), form)).setMember(member.member()).setErrorCode(member.error())
                            .setJoinedMember(member.joinedMember());
                    member.generation().ifPresent(wire::setGeneration);
                    member.joinedGeneration().ifPresent(wire::setJoinedGeneration);
                    actor(actors, member.actor()).addMemberReceipts(wire);
                }
            } else if (claim instanceof studio.goodlabs.kafka.kestrel.domain.assertion.WireAcksReport acks) {
                for (var receipt : acks.receipts()) {
                    var wire = ActorWireAcksObservation.newBuilder().setAction(ActionRefs.encode(receipt.action(), form)).setSent(receipt.sent()).setTransport(receipt.transport());
                    receipt.error().ifPresent(wire::setErrorCode);
                    actor(actors, receipt.actor()).addWireAcks(wire);
                }
            } else if (claim instanceof studio.goodlabs.kafka.kestrel.domain.assertion.OverlappingInitReport overlap) {
                for (var i : overlap.inits()) {
                    var wire = ActorTransactionInitReceipt.newBuilder().setAction(ActionRefs.encode(i.action(), form)).setStart(ActionRefs.encode(i.start(), form)).setErrorCode(i.error());
                    i.producerId().ifPresent(wire::setProducerId);
                    i.epoch().ifPresent(wire::setEpoch);
                    actor(actors, i.actor()).addTransactionInitReceipts(wire);
                }
                for (var p : overlap.probes()) actor(actors, p.actor()).addSupersededTransactionReceipts(ActorSupersededTransactionReceipt.newBuilder()
                        .setAction(ActionRefs.encode(p.action(), form)).addAllCodes(p.codes()));
            } else if (claim instanceof studio.goodlabs.kafka.kestrel.domain.assertion.NativeProducerIdentityReport identities) {
                for (var o : identities.observations()) actor(actors, o.actor()).addNativeProducerIdentities(NativeProducerIdentityObservation.newBuilder()
                        .setAction(ActionRefs.encode(o.action(), form)).setProducerId(o.producerId()).setProducerEpoch(o.producerEpoch()));
            } else if (claim instanceof studio.goodlabs.kafka.kestrel.domain.assertion.TransactionResolutionReport resolution) {
                for (var r : resolution.resolutions()) actor(actors, r.actor()).addTransactionResolutions(ActorTransactionResolutionObservation.newBuilder()
                        .setAction(ActionRefs.encode(r.action(), form)).setProduced(r.produced()).setProduceError(r.produceError()).setCommitAttempted(r.commitAttempted())
                        .setCommitted(r.committed()).setCommitError(r.commitError()).setAbortAttempted(r.abortAttempted()).setAbortError(r.abortError()));
                for (var r : resolution.recoveries()) actor(actors, r.actor()).addTransactionRecoveries(ActorTransactionRecoveryObservation.newBuilder()
                        .setAction(ActionRefs.encode(r.action(), form)).setPrior(ActionRefs.encode(r.prior(), form)).setSkipped(r.skipped()).setCommitted(r.committed()).setConsumed(r.consumed()));
            } else if (claim instanceof studio.goodlabs.kafka.kestrel.domain.assertion.PartitionedOffsetReport partitioned) {
                for (var receipt : partitioned.receipts()) {
                    var wire = ActorPartitionedOffsetObservation.newBuilder().setAction(ActionRefs.encode(receipt.action(), form));
                    for (var r : receipt.results()) wire.addResults(studio.goodlabs.kafka.kestrel.definition.internal.ActorWorkloadCodec.partitionOffset(r));
                    actor(actors, receipt.actor()).addPartitionedOffsets(wire);
                }
            } else if (claim instanceof studio.goodlabs.kafka.kestrel.domain.assertion.BatchOffsetFetchReport batchOffsets) {
                for (var receipt : batchOffsets.receipts()) {
                    var wire = ActorBatchOffsetObservation.newBuilder().setAction(ActionRefs.encode(receipt.action(), form));
                    for (var g : receipt.groups()) {
                        var result = GroupOffsetResult.newBuilder().setGroup(g.group()).setErrorCode(g.error());
                        g.offset().ifPresent(result::setOffset);
                        wire.addGroups(result);
                    }
                    actor(actors, receipt.actor()).addBatchOffsets(wire);
                }
            } else if (claim instanceof studio.goodlabs.kafka.kestrel.domain.assertion.BatchProduceReport batch) {
                for (var receipt : batch.receipts()) {
                    var wire = ActorBatchProduceObservation.newBuilder().setAction(ActionRefs.encode(receipt.action(), form));
                    receipt.errors().forEach((tp, error) -> wire.addEntities(ProduceEntityObservation.newBuilder()
                            .setPartition(TopicPartitionRef.newBuilder().setTopic(tp.topic()).setPartition(tp.partition())).setErrorCode(error)));
                    actor(actors, receipt.actor()).addBatchProduces(wire);
                }
            } else if (claim instanceof NamedLogReadReport reads) {
                for (var read : reads.reads()) report.addLogs(ActorLogObservation.newBuilder().setWitness(read.witness()).setElapsedMillis(read.elapsedMillis()).addAllValues(read.values()));
            } else if (claim instanceof studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadReport reads) {
                for (var read : reads.reads()) report.addReads(ActorReadReports.encode(read, form));
            } else if (claim instanceof studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationReport operations) {
                for (var receipt : operations.receipts()) report.addOperationReceipts(ClientOperationReports.encode(receipt, form));
            } else if (claim instanceof studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireReport wires) {
                for (var response : wires.responses()) report.addWireResponses(ActorWireReports.encode(response, form));
            } else if (claim instanceof CoordinatorDiscoveryReport coordinators) {
                for (var init : coordinators.inits()) actor(actors, init.actor()).addCoordinatorInits(ActorCoordinatorInitObservation.newBuilder()
                        .setAction(ActionRefs.encode(init.action(), form)).setLookup(ActionRefs.encode(init.lookup(), form)).setKey(init.key()).setNode(init.node())
                        .setErrorCode(init.error()).setEndpoint(init.endpoint()));
                for (var binding : coordinators.groupBindings()) actor(actors, binding.actor()).addGroupBindings(ActorGroupBindingObservation.newBuilder()
                        .setAction(ActionRefs.encode(binding.action(), form)).setLookupActor(binding.lookupActor()).setLookup(ActionRefs.encode(binding.lookup(), form))
                        .setGroup(binding.group()).setNode(binding.node()).setEndpoint(binding.endpoint()));
                for (var lookup : coordinators.lookups()) {
                    var wire = ActorCoordinatorLookupObservation.newBuilder().setAction(ActionRefs.encode(lookup.action(), form))
                            .setKind(lookup.kind() == studio.goodlabs.kafka.kestrel.domain.kafka.CoordinatorKind.GROUP
                                    ? CoordinatorKind.COORDINATOR_KIND_GROUP : CoordinatorKind.COORDINATOR_KIND_TRANSACTION)
                            .setVersion(lookup.version()).setAttempts(lookup.attempts()).addAllPrecedingErrors(lookup.precedingErrors());
                    for (var key : lookup.keys()) wire.addKeys(CoordinatorKeyObservation.newBuilder().setKey(key.key())
                            .setErrorCode(key.error()).setNode(key.node()).setEndpoint(key.endpoint()));
                    actor(actors, lookup.actor()).addCoordinatorLookups(wire);
                }
            } else if (claim instanceof studio.goodlabs.kafka.kestrel.domain.assertion.ShareCoordinatorReport shares) {
                for (var r : shares.receipts()) actor(actors, r.actor()).addShareCoordinatorReceipts(ActorShareCoordinatorReceipt.newBuilder()
                        .setAction(ActionRefs.encode(r.action(), form)).setKey(StateQueryCodec.shareKey(r.key())).setTopicId(r.topicId())
                        .setShare(coordinatorKey(r.share())).setGroup(coordinatorKey(r.group())));
            } else if (claim instanceof studio.goodlabs.kafka.kestrel.domain.assertion.ProtocolProbeReport probes) {
                for (var r : probes.receipts()) actor(actors, r.actor()).addProtocolProbeReceipts(ProtocolProbeReports.encodeReceipt(r, form));
            } else if (claim instanceof studio.goodlabs.kafka.kestrel.domain.assertion.ExternalNativeReport external) {
                for (var r : external.receipts()) actor(actors, r.actor()).addExternalActions(ActorExternalObservation.newBuilder().setAction(ActionRefs.encode(r.action(), form))
                        .setRuntime(r.runtime()).setCompleted(r.completed()).addAllValues(r.values()).addAllAcknowledgedValues(r.acknowledgedValues()));
            } else if (claim instanceof studio.goodlabs.kafka.kestrel.domain.assertion.ApiVersionReport versions) {
                for (var r : versions.probes()) {
                    var wire = ActorApiVersionsObservation.newBuilder().setAction(ActionRefs.encode(r.action(), form));
                    for (var range : r.ranges()) wire.addRanges(ApiVersionRangeObservation.newBuilder().setApi(range.api()).setMinimum(range.minimum()).setMaximum(range.maximum()));
                    actor(actors, r.actor()).addApiVersions(wire);
                }
            } else if (claim instanceof studio.goodlabs.kafka.kestrel.domain.assertion.ControllerExchangeReport controller) {
                for (var r : controller.receipts()) actor(actors, r.actor()).addControllerExchanges(ActorControllerObservation.newBuilder().setAction(ActionRefs.encode(r.action(), form))
                        .setBroker(r.broker()).setCreatedTopic(r.createdTopic()).setAttempts(r.attempts()));
            } else if (claim instanceof studio.goodlabs.kafka.kestrel.domain.assertion.OffsetDepartureReport departures) {
                for (var r : departures.receipts()) {
                    var wire = ActorOffsetReceipt.newBuilder().setAction(ActionRefs.encode(r.action(), form)).setGroup(r.group());
                    r.error().ifPresent(wire::setErrorCode);
                    r.offset().ifPresent(wire::setOffset);
                    r.departedStart().ifPresent(start -> wire.setDepartedStart(ActionRefs.encode(start, form)));
                    actor(actors, r.actor()).addOffsetReceipts(wire);
                }
            } else if (claim instanceof studio.goodlabs.kafka.kestrel.domain.assertion.KeyedBatchReport keyed) {
                for (var r : keyed.receipts()) {
                    var wire = ActorKeyedBatchObservation.newBuilder().setAction(ActionRefs.encode(r.action(), form));
                    for (var v : r.records()) wire.addRecords(KeyedRecordObservation.newBuilder().setPartition(v.partition()).setOffset(v.offset()).setKey(v.key()).setValue(v.value()));
                    actor(actors, r.actor()).addKeyedBatches(wire);
                }
            } else if (claim instanceof studio.goodlabs.kafka.kestrel.domain.assertion.ScopedTopicReport scoped) {
                for (var r : scoped.receipts()) actor(actors, r.actor()).addScopedTopicReceipts(ActorScopedTopicReceipt.newBuilder().setAction(ActionRefs.encode(r.action(), form))
                        .addAllMetadata(ScopedTopicReports.wire(r.metadata())).addAllProduce(ScopedTopicReports.wire(r.produce())));
            } else if (claim instanceof studio.goodlabs.kafka.kestrel.domain.assertion.TopicIdFetchReport fetches) {
                for (var r : fetches.receipts()) {
                    var wire = ActorWireFetchObservation.newBuilder().setAction(ActionRefs.encode(r.action(), form)).setPartition(r.partition())
                            .setTopicId(com.google.protobuf.ByteString.copyFrom(java.util.HexFormat.of().parseHex(r.topicId()))).setErrorCode(r.error());
                    r.extent().ifPresent(e -> wire.setHighWatermark(e.highWatermark()).setRecordBytes(e.recordBytes()).setMatchedToken(e.matchedToken()));
                    actor(actors, r.actor()).addWireFetches(wire);
                }
            } else if (claim instanceof studio.goodlabs.kafka.kestrel.domain.assertion.IntervalReport) {
                // The engine's own measurement of the plan's intervals: it is evidence the engine holds, not a receipt a consumer reports, so it has no wire form.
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

    private static ActorControlReceipt.Builder control(ControlLaneReport.Receipt receipt, ActionRefs.Form form) {
        if (receipt instanceof ControlLaneReport.Acknowledged ack) {
            var wire = ActorQueuedCallbacks.newBuilder().setActor(ack.actor());
            for (var c : ack.callbacks()) wire.addCallbacks(ActorControlAck.newBuilder().setPartition(c.partition()).setOffset(c.offset())
                    .setValue(c.value()).setError(c.error()));
            return ActorControlReceipt.newBuilder().setAction(ActionRefs.encode(ack.action(), form)).setAcknowledged(wire);
        }
        if (receipt instanceof ControlLaneReport.Quiet quiet) {
            return ActorControlReceipt.newBuilder().setAction(ActionRefs.encode(quiet.action(), form)).setQuiet(ActorQuietCallbacks.newBuilder()
                    .setActor(quiet.actor()).setElapsedNanos(quiet.elapsedNanos()).setCompletions(quiet.completions()));
        }
        if (receipt instanceof ControlLaneReport.Assignment assignment) {
            var wire = ActorAssignmentSnapshot.newBuilder();
            for (var m : assignment.members()) wire.addMembers(ActorAssignedMember.newBuilder().setActor(m.actor()).addAllPartitions(m.partitions()));
            return ActorControlReceipt.newBuilder().setAction(ActionRefs.encode(assignment.action(), form)).setAssignment(wire);
        }
        if (receipt instanceof ControlLaneReport.PartitionBinding binding) {
            return ActorControlReceipt.newBuilder().setAction(ActionRefs.encode(binding.action(), form)).setPartitionBinding(ActorPartitionBindingSnapshot.newBuilder()
                    .setActor(binding.actor()).setName(binding.name()).addAllOwned(binding.owned()));
        }
        if (receipt instanceof ControlLaneReport.Values values) {
            return ActorControlReceipt.newBuilder().setAction(ActionRefs.encode(values.action(), form)).setValues(ActorValuesSnapshot.newBuilder()
                    .setActor(values.actor()).addAllValues(values.values()).addAllErrors(values.errors()));
        }
        if (receipt instanceof ControlLaneReport.Processed p) {
            return ActorControlReceipt.newBuilder().setAction(ActionRefs.encode(p.action(), form)).setProcessed(ActorProcessedRecord.newBuilder()
                    .setActor(p.actor()).setInputTopic(p.inputTopic()).setInput(processedPosition(p.inputPartition(), p.inputOffset(), p.input()))
                    .setOutputTopic(p.outputTopic()).setOutput(processedPosition(p.outputPartition(), p.outputOffset(), p.output())));
        }
        if (receipt instanceof ControlLaneReport.Revocations revocations) {
            var wire = ActorRevocationSnapshot.newBuilder().setActor(revocations.actor());
            for (var event : revocations.events()) wire.addEvents(ActorRevocationObservation.newBuilder().addAllPartitions(event));
            return ActorControlReceipt.newBuilder().setAction(ActionRefs.encode(revocations.action(), form)).setRevocations(wire);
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
