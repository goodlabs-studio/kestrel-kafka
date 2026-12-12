// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import studio.goodlabs.kafka.kestrel.definition.internal.ActionRefs;
import java.util.HashSet;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorBinding;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorReportContract;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;

/** Validates the opt-in control-lane binding and bounded client claims. No Kafka witness is inferred. */
final class ActorReports {
    static final String FEATURE = studio.goodlabs.kafka.kestrel.definition.ScenarioFeatureRequirements.ACTOR_REPORT;
    static final int MAX_REPORT_BYTES = 128 * 1024;

    private ActorReports() {}

    private static boolean typedAttempt(RemoteProto.ActorProduceAttempt attempt) { return !attempt.getTopic().isEmpty() || attempt.getOutcome()==RemoteProto.ProducerAttemptOutcome.PRODUCER_ATTEMPT_OUTCOME_CLIENT_FAILURE; }
    static RemoteProto.ActorBinding binding(RemoteProto.CreateRunRequest request) {
        boolean negotiated = request.getRequiredFeaturesList().contains(FEATURE);
        var definition = request.getDefinition();
        if(!negotiated && definition.getWorkload().getActorPlan().getActionsList().stream().anyMatch(a->ControlLaneReports.requiresBinding(a) || a.hasProtocolProbePair() || a.hasScopedTopicExchange() || a.hasShareCoordinatorLookup() || OverlappingInitReports.typedAction(a) || OutstandingRequestReports.typedAction(a) || a.hasControllerExchange() || ExternalNativeReports.typedAction(a) || a.hasMetadataPipeline() || a.getPollRecords().getErrorPolicyValue()!=0 || a.hasProduceKeyed() || a.hasPollProduced() || a.hasWireAcksProduce() || a.hasResolveTransaction() || a.hasSettleTransaction() || a.hasRecoverTransaction() || a.hasOpenAbandonablePoll() || a.hasResetAbandonablePoll() || a.hasWireThrottleProbe() || a.hasNativeTimedProduce() || a.hasWireBatchProduce() || a.hasCheckConsumerErrors() || a.hasCaptureLeaderEpoch() || a.hasEpochEndOffset() || a.hasOpenSubscription() || a.hasPollTopicRecords() || a.hasSetFetchPaused() || a.hasOpenDiscovery() || a.hasAwaitDiscovery() || a.hasWaitInterval() || a.hasBatchOffsetFetch() || a.hasPartitionedOffsetCommit() || a.hasPartitionedOffsetFetch() || a.hasBindGroupCoordinator() || a.hasLookupCoordinator() || a.hasInitAtCoordinator() || a.hasFailedCommit() || a.hasStageTransactionalOffset() || a.hasStableOffsetFetch() || a.hasObserveProducerIdentity() || a.hasPollRecords() || a.hasNativeListOffset() || a.hasAwaitDirectFetch() || a.hasWireMetadata() || a.hasProduceAttempt() && typedAttempt(a.getProduceAttempt()))) throw RemoteErrors.unsupportedFeatures(java.util.List.of(FEATURE));
        if (request.hasActorBinding() && !negotiated) throw RemoteErrors.unsupportedFeatures(java.util.List.of(FEATURE));
        if (!request.hasActorBinding()) {
            if(definition.getWorkload().hasActorPlan() && (definition.getWorkload().getActorPlan().getActionsList().stream().anyMatch(a->ControlLaneReports.requiresBinding(a) || a.hasProtocolProbePair() || a.hasScopedTopicExchange() || a.hasShareCoordinatorLookup() || OverlappingInitReports.typedAction(a) || OutstandingRequestReports.typedAction(a) || a.hasControllerExchange() || ExternalNativeReports.typedAction(a) || a.hasProduceKeyed() || a.hasPollProduced() || a.hasMetadataPipeline() || a.getPollRecords().getErrorPolicyValue()!=0 || a.hasWireAcksProduce() || a.hasResolveTransaction() || a.hasSettleTransaction() || a.hasRecoverTransaction() || a.hasOpenAbandonablePoll() || a.hasResetAbandonablePoll() || a.hasWireThrottleProbe() || a.hasNativeTimedProduce() || a.hasWireBatchProduce() || a.hasCheckConsumerErrors() || a.hasCaptureLeaderEpoch() || a.hasEpochEndOffset() || a.hasOpenSubscription() || a.hasPollTopicRecords() || a.hasSetFetchPaused() || a.hasOpenDiscovery() || a.hasAwaitDiscovery() || a.hasWaitInterval() || a.hasBatchOffsetFetch() || a.hasPartitionedOffsetCommit() || a.hasPartitionedOffsetFetch() || a.hasBindGroupCoordinator() || a.hasLookupCoordinator() || a.hasInitAtCoordinator() || a.hasFailedCommit() || a.hasStageTransactionalOffset() || a.hasStableOffsetFetch() || a.hasObserveProducerIdentity() || a.hasPollRecords() || a.hasNativeListOffset() || a.hasAwaitDirectFetch() || a.hasWireMetadata() || a.hasWirePartitionRead() && (a.getWirePartitionRead().getVersion()==16 || a.getWirePartitionRead().getVersion()==13)) || definition.getWorkload().getActorPlan().getActorsList().stream().anyMatch(a->a.getRole()==RemoteProto.WorkloadActorRole.WORKLOAD_ACTOR_ROLE_MANUAL_GROUP_CONSUMER))) throw invalid("new native/wire operations require a typed actor report binding");
            if (negotiated && definition.getWorkload().hasActorPlan()) throw invalid("actor binding is required");
            return null;
        }
        var binding = request.getActorBinding();
        if (!definition.getWorkload().hasActorPlan() || hasUnknown(binding) || binding.getSerializedSize() > 8192) {
            throw invalid("invalid actor binding");
        }
        try { domainBinding(binding).validate(definition.getWorkload().getActorPlan().getInterventionCheckpointsList()); }
        catch (IllegalArgumentException malformed) { throw invalid(malformed.getMessage()); }
        return binding;
    }

    static ActorBinding.Intervention intervention(RemoteProto.InterventionBinding binding) {
        var mode = switch (binding.getMode()) {
            case INTERVENTION_MODE_DIRECT_CONTROL -> ActorBinding.Mode.DIRECT_CONTROL;
            case INTERVENTION_MODE_EXTERNAL -> ActorBinding.Mode.EXTERNAL;
            default -> throw new IllegalArgumentException("unknown intervention mode");
        };
        return new ActorBinding.Intervention(binding.getCheckpoint(), mode, binding.getActionId());
    }

    /**
     * The intervention choices a PreflightRun {@code external} binding names, decoded as {@link #binding} decodes a CreateRun's: a
     * definition with a typed plan always has one (possibly with no choices), a definition without one has none unless the message
     * says something, which the shared admission then refuses as a mismatch. Malformed or oversized is INVALID_ARGUMENT.
     */
    static java.util.Optional<ActorBinding> externalBinding(RemoteProto.ActorBinding binding, boolean typedPlan) {
        if (hasUnknown(binding) || binding.getSerializedSize() > 8192) throw invalid("invalid actor binding");
        if (!typedPlan && binding.equals(RemoteProto.ActorBinding.getDefaultInstance())) return java.util.Optional.empty();
        try { return java.util.Optional.of(domainBinding(binding)); }
        catch (IllegalArgumentException malformed) { throw invalid(malformed.getMessage()); }
    }

    private static ActorBinding domainBinding(RemoteProto.ActorBinding binding) {
        return new ActorBinding(binding.getClientProfile(), binding.getInterventionsList().stream().map(ActorReports::intervention).toList());
    }

    static void receipt(RemoteProto.ActorBinding binding, String checkpoint, RemoteProto.InterventionReceipt receipt) {
        try {
            if (receipt != null && (!receipt.hasBinding() || hasUnknown(receipt))) throw new IllegalArgumentException("invalid intervention receipt");
            if (binding == null) {
                if (receipt != null) throw new IllegalArgumentException("receipt requires actor binding");
            } else domainBinding(binding).validateReceipt(checkpoint, receipt == null ? null : intervention(receipt.getBinding()));
        } catch (IllegalArgumentException bad) { throw invalid(bad.getMessage()); }
    }

    static void report(RemoteProto.ActorWorkload workload, RemoteProto.ActorCompletionReport report) {
        if (report == null || report.getSerializedSize() > MAX_REPORT_BYTES || hasUnknown(report)) {
            throw invalid("actor report missing, unknown or exceeds the report bound");
        }
        try {
            // Every reference of the report is in the plan's own form; one in the other form is refused, not read.
            ActionRefs.requireForm(report, ActionRefs.formOf(workload));
            ActorReportContract.validateEnvelope(ReportActions.planIds(workload), workload.getActorsList().stream().map(a -> a.getId()).toList(),
                    report.getCompletedList().stream().map(ActionRefs::idOf).toList(), report.getActorsList().stream().map(a -> a.getActor()).toList());
        } catch (IllegalArgumentException bad) { throw invalid(bad.getMessage()); }
        final java.util.Map<studio.goodlabs.kafka.kestrel.domain.identity.ActionId,Integer> resolved;
        try {resolved=ControlLaneReports.validate(workload,report);}
        catch(IllegalArgumentException bad){throw invalid(bad.getMessage());}
        for (var observation : report.getActorsList()) {
            CoordinatorReports.validate(workload,observation);
            NativeConsumerReports.validate(workload,observation);
            ProtocolExchangeReports.validate(workload,observation);
            OutstandingRequestReports.validate(workload,observation);
            ScopedTopicReports.validate(workload,observation);
            ProtocolProbeReports.validate(workload,observation);
            ShareCoordinatorReports.validate(workload,observation);
            OverlappingInitReports.validate(workload,observation);
            OffsetDepartureReports.validate(workload,observation);
            ControllerReports.validate(workload,observation);
            ExternalNativeReports.validate(workload,observation);
            WireAcksReports.validate(workload,observation);
            BatchProduceReports.validate(workload,observation);
            LeaderEpochReports.validate(workload,observation);
            BatchOffsetReports.validate(workload,observation);
            PartitionedOffsetReports.validate(workload,observation);
            ProducerOutcomeReports.validate(workload,observation,resolved);
            for (var record : observation.getRecordsList()) {
                if (record.getPartition() < 0 || record.getOffset() < 0) throw invalid("invalid record observation");
            }
            for (var ack : observation.getAcknowledgementsList()) {
                if (ack.getPartition() < 0 || (ack.getError().isEmpty() && ack.getOffset() < -1)) throw invalid("invalid acknowledgement observation");
            }
            for (var revocation : observation.getRevocationsList()) {
                if (revocation.getPartitionsList().stream().anyMatch(p -> p < 0)
                        || new HashSet<>(revocation.getPartitionsList()).size() != revocation.getPartitionsCount()) throw invalid("invalid revocation observation");
            }
        }
        TopicIncarnationReports.validate(workload,report);
        ReportActions.admit(()->NamedLogReadReports.domain(workload,report));
        ActorReadReports.domain(workload,report);
        ClientOperationReports.domain(workload,report);
        ActorWireReports.domain(workload,report);
        TransactionResolutionReports.validate(workload,report);
        KeyedReports.validate(workload,report);
        CoordinatorReports.validateBindings(workload,report);
        for (var c : report.getCoordinatorsList()) {
            if (c.getWitness().isBlank() || c.getGroup().isBlank() || c.getNode() < 0) throw invalid("invalid coordinator observation");
        }
    }

    static boolean allowedExactPollErrors(RemoteProto.ActorPollRecords exact,RemoteProto.ActorNativePollObservation poll){
        var policy=switch(exact.getErrorPolicy()){
            case POLL_ERROR_POLICY_UNSPECIFIED -> studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.PollErrors.STRICT;
            case POLL_ERROR_POLICY_DATA_LOSS_ONLY -> studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.PollErrors.DATA_LOSS_ONLY;
            case POLL_ERROR_POLICY_ANY -> studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.PollErrors.ANY;
            default -> null;
        };
        return policy!=null && studio.goodlabs.kafka.kestrel.domain.scenario.NativeConsumerAdmission.allowedErrors(policy,poll.getErrorsList(),poll.getKafkaErrorCodesList());
    }
    private static boolean hasUnknown(com.google.protobuf.Message message) {
        if (!message.getUnknownFields().asMap().isEmpty()) return true;
        for (var field : message.getAllFields().entrySet()) {
            if (field.getKey().getJavaType() != com.google.protobuf.Descriptors.FieldDescriptor.JavaType.MESSAGE) continue;
            if (field.getKey().isRepeated()) {
                for (Object item : (java.util.List<?>) field.getValue()) if (hasUnknown((com.google.protobuf.Message) item)) return true;
            } else if (hasUnknown((com.google.protobuf.Message) field.getValue())) return true;
        }
        return false;
    }

    private static RuntimeException invalid(String message) {
        return RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT, message);
    }
}
