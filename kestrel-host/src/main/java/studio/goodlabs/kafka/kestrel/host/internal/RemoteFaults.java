// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import java.util.Optional;
import studio.goodlabs.kafka.kestrel.application.port.in.FaultState;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.Occurrence;
import studio.goodlabs.kafka.kestrel.domain.fault.OccurrenceScope;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestSelector;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleAction;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;

/**
 * The mapping between the remote fault messages and the domain's {@link FaultRule} and {@link FaultState} (B5).
 * No semantics live here beyond the representation rules of the schema: nothing is defaulted (an api key or an error code
 * that is not set is refused, because 0 is a real value), a rule that does not say what it means is refused
 * {@code INVALID_ARGUMENT} before anything changes, and a value this host does not know (a phase or a scope newer than
 * this schema) is refused {@code UNSUPPORTED}, never read as another one.
 */
final class RemoteFaults {

    private RemoteFaults() {}

    /**
     * The domain rule, or a refusal for anything that does not state a complete rule this host knows. {@code holds} says
     * whether this host serves the hold actions: one that does not refuses them UNSUPPORTED naming the feature, never as an
     * action it does not know.
     */
    static FaultRule toDomain(RemoteProto.FaultRuleSpec spec, boolean holds) {
        try {
            if (!spec.hasSelector()) {
                throw new IllegalArgumentException("the rule must state its selector");
            }
            RequestPhase phase = phase(spec.getPhase(), spec.getPhaseValue());
            return new FaultRule(new RuleId(spec.getRuleId()), selector(spec.getSelector()), phase, action(spec.getAction(), phase, holds));
        } catch (IllegalArgumentException | NullPointerException bad) {
            throw invalid(String.valueOf(bad.getMessage()));
        }
    }

    /** A selector as a domain selector, refused INVALID_ARGUMENT or UNSUPPORTED as {@link #toDomain} would: for a scenario's wait step. */
    static RequestSelector selectorToDomain(RemoteProto.FaultSelector wire) {
        try {
            return selector(wire);
        } catch (IllegalArgumentException | NullPointerException bad) {
            throw invalid(String.valueOf(bad.getMessage()));
        }
    }

    private static io.grpc.StatusRuntimeException invalid(String hint) {
        return RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT, hint);
    }

    private static RequestSelector selector(RemoteProto.FaultSelector wire) {
        if (!wire.hasApiKey()) {
            throw new IllegalArgumentException("the selector must state its api key (0 is Produce, so not set is not 0)");
        }
        Optional<String> topic = wire.hasTopic() ? Optional.of(wire.getTopic()) : Optional.empty();
        Optional<Integer> partition = wire.hasPartition() ? Optional.of(wire.getPartition()) : Optional.empty();
        Optional<String> group = wire.hasGroup() ? Optional.of(wire.getGroup()) : Optional.empty();
        return new RequestSelector(
                KafkaApiKey.of(wire.getApiKey()), topic, partition, group,
                new Occurrence(wire.getOccurrence(), scope(wire.getScope(), wire.getScopeValue()), times(wire)),
                wire.hasBrokerId() ? Optional.of(wire.getBrokerId()) : Optional.empty(),
                wire.hasIncludePending() && wire.getIncludePending());
    }

    private static studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch patch(RemoteProto.ResponsePatchSpec wire) {
        switch (wire.getPatchCase()) {
            case DROP_BROKER:
                if (!wire.getDropBroker().hasBrokerId()) {
                    throw new IllegalArgumentException("a drop-broker patch states its broker (0 is a real broker, so not set is not 0)");
                }
                return new studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.DropBroker(wire.getDropBroker().getBrokerId());
            case REWRITE_BROKER: {
                RemoteProto.RewriteBrokerPatch p = wire.getRewriteBroker();
                if (!p.hasBrokerId() || !p.hasHost() || !p.hasPort()) {
                    throw new IllegalArgumentException("a rewrite-broker patch states its broker, host and port");
                }
                return new studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.RewriteBroker(p.getBrokerId(), p.getHost(), p.getPort());
            }
            case SET_PARTITION_LEADER: {
                RemoteProto.SetPartitionLeaderPatch p = wire.getSetPartitionLeader();
                if (!p.hasTopic() || !p.hasPartition() || !p.hasLeader()) {
                    throw new IllegalArgumentException("a set-leader patch states its topic, partition and leader (0 is real)");
                }
                return new studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.SetPartitionLeader(p.getTopic(), p.getPartition(), p.getLeader());
            }
            case SET_PARTITION_ERROR: {
                RemoteProto.SetPartitionErrorPatch p = wire.getSetPartitionError();
                if (!p.hasTopic() || !p.hasPartition() || !p.hasErrorCode()) {
                    throw new IllegalArgumentException("a set-partition-error patch states its topic, partition and error code");
                }
                return new studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.SetPartitionError(
                        p.getTopic(), p.getPartition(), KafkaErrorCode.of(p.getErrorCode()));
            }
            case SET_COORDINATOR_ERROR: {
                RemoteProto.SetCoordinatorErrorPatch p = wire.getSetCoordinatorError();
                if (!p.hasKey() || !p.hasErrorCode()) {
                    throw new IllegalArgumentException("a set-coordinator-error patch states its key and error code");
                }
                return new studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.SetCoordinatorError(
                        p.getKey(), KafkaErrorCode.of(p.getErrorCode()));
            }
            case SET_HIGH_WATERMARK: {
                RemoteProto.SetHighWatermarkPatch p = wire.getSetHighWatermark();
                if (!p.hasTopic() || !p.hasPartition() || !p.hasOffset()) {
                    throw new IllegalArgumentException("a set-high-watermark patch states its topic, partition and offset (0 is real)");
                }
                return new studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.SetHighWatermark(p.getTopic(), p.getPartition(), p.getOffset());
            }
            case SET_LAST_STABLE_OFFSET: {
                RemoteProto.SetLastStableOffsetPatch p = wire.getSetLastStableOffset();
                if (!p.hasTopic() || !p.hasPartition() || !p.hasOffset()) {
                    throw new IllegalArgumentException("a set-last-stable-offset patch states its topic, partition and offset (0 is real)");
                }
                return new studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.SetLastStableOffset(p.getTopic(), p.getPartition(), p.getOffset());
            }
            case SET_PARTITION_REPLICAS: {
                RemoteProto.SetPartitionReplicasPatch p = wire.getSetPartitionReplicas();
                if (!p.hasTopic() || !p.hasPartition() || p.getReplicasCount() == 0) {
                    throw new IllegalArgumentException("a set-partition-replicas patch states its topic, partition and at least one replica");
                }
                return new studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.SetPartitionReplicas(p.getTopic(), p.getPartition(), p.getReplicasList(), p.getIsrList());
            }
            case SET_PREFERRED_READ_REPLICA: {
                RemoteProto.SetPreferredReadReplicaPatch p = wire.getSetPreferredReadReplica();
                if (!p.hasTopic() || !p.hasPartition() || !p.hasReplica()) {
                    throw new IllegalArgumentException("a set-preferred-read-replica patch states its topic, partition and replica (0 is real)");
                }
                return new studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.SetPreferredReadReplica(p.getTopic(), p.getPartition(), p.getReplica());
            }
            case SET_TOPIC_ERROR: {
                RemoteProto.SetTopicErrorPatch p = wire.getSetTopicError();
                if (!p.hasTopic() || !p.hasErrorCode()) {
                    throw new IllegalArgumentException("a set-topic-error patch states its topic and error code");
                }
                return new studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.SetTopicError(p.getTopic(), KafkaErrorCode.of(p.getErrorCode()));
            }
            case SET_LEADER_EPOCH: {
                RemoteProto.SetLeaderEpochPatch p = wire.getSetLeaderEpoch();
                if (!p.hasTopic() || !p.hasPartition() || !p.hasEpoch()) {
                    throw new IllegalArgumentException("a set-leader-epoch patch states its topic, partition and epoch (0 is real)");
                }
                return new studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.SetLeaderEpoch(p.getTopic(), p.getPartition(), p.getEpoch());
            }
            case ADVANCE_LEADER_EPOCH: {
                var p = wire.getAdvanceLeaderEpoch();
                if (!p.hasTopic() || !p.hasPartition() || !p.hasDelta()) {
                    throw new IllegalArgumentException("an advance-leader-epoch patch states its topic, partition and positive delta");
                }
                return new studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.AdvanceLeaderEpoch(p.getTopic(), p.getPartition(), p.getDelta());
            }
            case APPEND_PARTITION_REPLICAS: {
                RemoteProto.AppendPartitionReplicasPatch p = wire.getAppendPartitionReplicas();
                if (!p.hasTopic() || !p.hasPartition() || p.getReplicasCount() == 0) {
                    throw new IllegalArgumentException("an append-partition-replicas patch states its topic, partition and at least one replica");
                }
                return new studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.AppendPartitionReplicas(p.getTopic(), p.getPartition(), p.getReplicasList());
            }
            case SET_OFFLINE_REPLICAS: {
                RemoteProto.SetOfflineReplicasPatch p = wire.getSetOfflineReplicas();
                if (!p.hasTopic() || !p.hasPartition() || p.getReplicasCount() == 0) {
                    throw new IllegalArgumentException("a set-offline-replicas patch states its topic, partition and at least one replica");
                }
                return new studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.SetOfflineReplicas(p.getTopic(), p.getPartition(), p.getReplicasList());
            }
            case SET_LOG_START_OFFSET: {
                RemoteProto.SetLogStartOffsetPatch p = wire.getSetLogStartOffset();
                if (!p.hasTopic() || !p.hasPartition() || !p.hasOffset()) {
                    throw new IllegalArgumentException("a set-log-start-offset patch states its topic, partition and offset (0 is real)");
                }
                return new studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.SetLogStartOffset(p.getTopic(), p.getPartition(), p.getOffset());
            }
            case STRIP_RECORDS: {
                RemoteProto.StripRecordsPatch p = wire.getStripRecords();
                if (!p.hasTopic() || !p.hasPartition()) {
                    throw new IllegalArgumentException("a strip-records patch states its topic and partition (0 is real)");
                }
                return new studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.StripRecords(p.getTopic(), p.getPartition());
            }
            case SET_THROTTLE:
                if (!wire.getSetThrottle().hasMillis()) {
                    throw new IllegalArgumentException("a set-throttle patch states its time (0 is real)");
                }
                return new studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.SetThrottle(wire.getSetThrottle().getMillis());
            case CAPTURE_RESPONSE:
                if (!wire.getCaptureResponse().hasSnapshot()) {
                    throw new IllegalArgumentException("a capture names its snapshot");
                }
                return new studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.CaptureResponse(wire.getCaptureResponse().getSnapshot());
            case REPLAY_RESPONSE:
                if (!wire.getReplayResponse().hasSnapshot()) {
                    throw new IllegalArgumentException("a replay names its snapshot");
                }
                return new studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.ReplayResponse(wire.getReplayResponse().getSnapshot());
            case SET_CONTROLLER_ID:
                if (!wire.getSetControllerId().hasBrokerId()) {
                    throw new IllegalArgumentException("a controller id patch states the broker");
                }
                return new studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.SetControllerId(wire.getSetControllerId().getBrokerId());
            case CORRUPT_FRAME: {
                if (!wire.getCorruptFrame().hasMode()) {
                    throw new IllegalArgumentException("a frame corruption states its mode");
                }
                if (wire.getCorruptFrame().hasKeepBytes()) {
                    if (wire.getCorruptFrame().getMode() != RemoteProto.FrameCorruption.FRAME_CORRUPTION_TRUNCATE) {
                        throw new IllegalArgumentException("keep_bytes belongs to a truncation only");
                    }
                    long keep = Integer.toUnsignedLong(wire.getCorruptFrame().getKeepBytes());
                    if (keep < 1 || keep > studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.CorruptFrame.MAX_KEEP_BYTES) {
                        throw new IllegalArgumentException("a truncation keeps 1 to "
                                + studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.CorruptFrame.MAX_KEEP_BYTES + " bytes: " + keep);
                    }
                    return studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.CorruptFrame.truncateKeeping((int) keep);
                }
                switch (wire.getCorruptFrame().getMode()) {
                    case FRAME_CORRUPTION_WRONG_CORRELATION_ID:
                        return new studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.CorruptFrame(
                                studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.CorruptFrame.Mode.WRONG_CORRELATION_ID);
                    case FRAME_CORRUPTION_GARBAGE_BODY:
                        return new studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.CorruptFrame(
                                studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.CorruptFrame.Mode.GARBAGE_BODY);
                    case FRAME_CORRUPTION_TRUNCATE:
                        return new studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.CorruptFrame(
                                studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.CorruptFrame.Mode.TRUNCATE);
                    default:
                        throw new IllegalArgumentException("a frame corruption names no mode, or one this host does not know");
                }
            }
            default:
                throw new IllegalArgumentException("a patch names no operation");
        }
    }

    /** Not set is once; 0 and anything below -1 are refused, never read as once. */
    private static int times(RemoteProto.FaultSelector wire) {
        if (!wire.hasOccurrenceTimes()) {
            return 1;
        }
        int times = wire.getOccurrenceTimes();
        if (times == 0 || times < Occurrence.PERSISTENT) {
            throw new IllegalArgumentException("occurrence_times is 1 or more, or -1 for every request: " + times);
        }
        return times;
    }

    private static OccurrenceScope scope(RemoteProto.OccurrenceScope wire, int number) {
        switch (wire) {
            case OCCURRENCE_SCOPE_CLUSTER:
                return OccurrenceScope.CLUSTER;
            case OCCURRENCE_SCOPE_BROKER:
                return OccurrenceScope.BROKER;
            case OCCURRENCE_SCOPE_TOPIC_PARTITION:
                return OccurrenceScope.TOPIC_PARTITION;
            case UNRECOGNIZED:
                throw RemoteErrors.unsupportedFeatures(java.util.List.of("fault.selector.scope." + number));
            default:
                throw new IllegalArgumentException("the selector must state the scope its occurrence counts in");
        }
    }

    private static RequestPhase phase(RemoteProto.RequestPhase wire, int number) {
        switch (wire) {
            case REQUEST_PHASE_BEFORE_APPLY:
                return RequestPhase.BEFORE_APPLY;
            case REQUEST_PHASE_AFTER_APPLY_BEFORE_RESPONSE:
                return RequestPhase.AFTER_APPLY_BEFORE_RESPONSE;
            case REQUEST_PHASE_BEFORE_SEND:
                return RequestPhase.BEFORE_SEND;
            case UNRECOGNIZED:
                throw RemoteErrors.unsupportedFeatures(java.util.List.of("fault.phase." + number));
            default:
                throw new IllegalArgumentException("the rule must state the phase its action executes at");
        }
    }

    private static RuleAction action(RemoteProto.FaultAction wire, RequestPhase phase, boolean holds) {
        switch (wire.getKindCase()) {
            case RETURN_ERROR:
                if (!wire.getReturnError().hasErrorCode()) {
                    throw new IllegalArgumentException("an error action must state its error code (0 is a real code, so not set is not 0)");
                }
                return new RuleAction.ReturnError(KafkaErrorCode.of(wire.getReturnError().getErrorCode()));
            case PATCH_RESPONSE: {
                if (phase != RequestPhase.BEFORE_SEND) {
                    throw new IllegalArgumentException("a response is patched before it is sent: its phase is before send");
                }
                java.util.List<studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch> patches = new java.util.ArrayList<>();
                for (RemoteProto.ResponsePatchSpec patch : wire.getPatchResponse().getPatchesList()) {
                    patches.add(patch(patch));
                }
                if (patches.isEmpty()) {
                    throw new IllegalArgumentException("a patch names at least one operation");
                }
                return new RuleAction.PatchResponse(patches);
            }
            case APPLY_MUTATION:
                if (phase != RequestPhase.BEFORE_APPLY) {
                    throw new IllegalArgumentException("a mutation trigger handles the request natively first and completes before its response: its phase is before apply");
                }
                if (!wire.getApplyMutation().hasMutation()) {
                    throw new IllegalArgumentException("a mutation trigger must state its mutation");
                }
                return new RuleAction.ApplyMutation(RemoteScenarios.mutation("apply_mutation", wire.getApplyMutation().getMutation(), false));
            case RETURN_PARTITION_ERROR:
                if (!wire.getReturnPartitionError().hasErrorCode()) {
                    throw new IllegalArgumentException("a partition error action must state its error code (0 is a real code, so not set is not 0)");
                }
                if (phase != RequestPhase.BEFORE_APPLY) {
                    throw new IllegalArgumentException("a partial error keeps the other partitions' effect: its phase is before apply");
                }
                return new RuleAction.ReturnPartitionError(KafkaErrorCode.of(wire.getReturnPartitionError().getErrorCode()));
            case DISCONNECT_CONNECTION:
                return new RuleAction.DisconnectConnection();
            case OBSERVE:
                if (phase != RequestPhase.BEFORE_APPLY) {
                    throw new IllegalArgumentException("an observe rule counts a match as the request arrives: its phase is before apply");
                }
                return new RuleAction.Observe();
            case HOLD_REQUEST:
                if (!holds) {
                    throw RemoteErrors.unsupportedFeatures(java.util.List.of(HostCore.FEATURE_HOLD_REQUEST));
                }
                if (phase != RequestPhase.BEFORE_APPLY) {
                    throw new IllegalArgumentException("a request is held before it is applied: its phase is before apply");
                }
                return holdRequest(wire.getHoldRequest());
            case WITHHOLD_RESPONSE:
                if (!holds) {
                    throw RemoteErrors.unsupportedFeatures(java.util.List.of(HostCore.FEATURE_WITHHOLD_RESPONSE));
                }
                if (phase != RequestPhase.BEFORE_SEND) {
                    throw new IllegalArgumentException("a response is withheld before it is sent: its phase is before send");
                }
                return withholdResponse(wire.getWithholdResponse());
            case RESET_CONNECTION:
                return new RuleAction.ResetConnection();
            default:
                throw new IllegalArgumentException("the rule must state an action this host knows");
        }
    }

    private static java.util.Optional<java.time.Duration> bound(boolean set, int millis) {
        if (!set) {
            return java.util.Optional.empty();
        }
        // An unsigned wire value above Integer.MAX_VALUE reads as a negative int here; 0 is a bound that is too short, not no bound.
        return java.util.Optional.of(java.time.Duration.ofMillis(Integer.toUnsignedLong(millis)));
    }

    private static RuleAction holdRequest(RemoteProto.HoldRequestAction wire) {
        return new RuleAction.HoldRequest(bound(wire.hasReleaseAfterMillis(), wire.getReleaseAfterMillis()),
                wire.hasAnswerOnReleaseErrorCode()
                        ? java.util.Optional.of(studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode.of(wire.getAnswerOnReleaseErrorCode()))
                        : java.util.Optional.empty());
    }

    private static RuleAction withholdResponse(RemoteProto.WithholdResponseAction wire) {
        return new RuleAction.WithholdResponse(bound(wire.hasReleaseAfterMillis(), wire.getReleaseAfterMillis()),
                wire.hasReplaceWithSnapshot() ? java.util.Optional.of(wire.getReplaceWithSnapshot()) : java.util.Optional.empty(),
                bound(wire.hasRetainOnPeerCloseMillis(), wire.getRetainOnPeerCloseMillis()));
    }

    static RemoteProto.ResponseDelivery toWire(studio.goodlabs.kafka.kestrel.domain.event.ResponseDelivery delivery) {
        RemoteProto.ResponseDelivery.Builder out = RemoteProto.ResponseDelivery.newBuilder()
                .setOutcome(switch (delivery.outcome()) {
                    case WRITTEN -> RemoteProto.ResponseDeliveryOutcome.RESPONSE_DELIVERY_OUTCOME_WRITTEN;
                    case WRITE_FAILED -> RemoteProto.ResponseDeliveryOutcome.RESPONSE_DELIVERY_OUTCOME_WRITE_FAILED;
                    case PEER_CLOSED -> RemoteProto.ResponseDeliveryOutcome.RESPONSE_DELIVERY_OUTCOME_PEER_CLOSED;
                })
                .setAttempt(switch (delivery.attempt()) {
                    case NOT_ATTEMPTED -> RemoteProto.WriteAttempt.WRITE_ATTEMPT_NOT_ATTEMPTED;
                    case ACCEPTED -> RemoteProto.WriteAttempt.WRITE_ATTEMPT_ACCEPTED;
                    case FAILED -> RemoteProto.WriteAttempt.WRITE_ATTEMPT_FAILED;
                });
        delivery.peerClose().ifPresent(p -> out.setPeerClose(switch (p) {
            case FIN -> RemoteProto.PeerCloseKind.PEER_CLOSE_KIND_FIN;
            case RST -> RemoteProto.PeerCloseKind.PEER_CLOSE_KIND_RST;
            case READ_ERROR -> RemoteProto.PeerCloseKind.PEER_CLOSE_KIND_READ_ERROR;
        }));
        delivery.errorClass().ifPresent(out::setErrorClass);
        return out.build();
    }

    static RemoteProto.HoldState toWire(studio.goodlabs.kafka.kestrel.domain.event.HoldState state) {
        switch (state) {
            case RELEASED:
                return RemoteProto.HoldState.HOLD_STATE_RELEASED;
            case DISCARDED:
                return RemoteProto.HoldState.HOLD_STATE_DISCARDED;
            default:
                throw new IllegalStateException("unmapped hold state " + state);
        }
    }

    static RemoteProto.HoldCause toWire(studio.goodlabs.kafka.kestrel.domain.event.HoldCause cause) {
        switch (cause) {
            case RELEASE_REQUESTED:
                return RemoteProto.HoldCause.HOLD_CAUSE_RELEASE_REQUESTED;
            case CONNECTION_LOST:
                return RemoteProto.HoldCause.HOLD_CAUSE_CONNECTION_LOST;
            case SESSION_CLOSED:
                return RemoteProto.HoldCause.HOLD_CAUSE_SESSION_CLOSED;
            case BOUND_EXPIRED:
                return RemoteProto.HoldCause.HOLD_CAUSE_BOUND_EXPIRED;
            case RETENTION_EXPIRED:
                return RemoteProto.HoldCause.HOLD_CAUSE_RETENTION_EXPIRED;
            default:
                throw new IllegalStateException("unmapped hold cause " + cause);
        }
    }

    static RemoteProto.FaultState toWire(FaultState state) {
        switch (state) {
            case ARMED:
                return RemoteProto.FaultState.FAULT_STATE_ARMED;
            case MATCHED:
                return RemoteProto.FaultState.FAULT_STATE_MATCHED;
            case APPLIED:
                return RemoteProto.FaultState.FAULT_STATE_APPLIED;
            case DISARMED:
                return RemoteProto.FaultState.FAULT_STATE_DISARMED;
            default:
                throw new IllegalStateException("unmapped fault state " + state);
        }
    }
}
