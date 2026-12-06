// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import java.util.HashSet;
import java.util.Set;
import java.util.regex.Pattern;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;

/** Validates the opt-in control-lane binding and bounded client claims. No Kafka witness is inferred. */
final class ActorReports {
    static final String FEATURE = "scenario.actor-report.v1";
    static final int MAX_REPORT_BYTES = 128 * 1024;
    private static final Pattern ID = Pattern.compile("[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}");

    private ActorReports() {}

    static boolean metadataMatches(RemoteProto.ActorWireMetadata wanted,RemoteProto.ActorWireMetadataObservation actual) {
        if(wanted.getRetryFreshTransport()!=actual.hasTransportAttempts() || actual.hasTransportAttempts() && actual.getTransportAttempts()<1)return false;
        if(!actual.hasTopicError() || actual.getTopicError()!=wanted.getExpectedTopicError() || !actual.getTopic().equals(wanted.getTopic()) || actual.getPartitionsCount()!=wanted.getPartitionsCount() || actual.getBrokersCount()==0 || !validBrokerIds(actual.getBrokersList()) || actual.getBrokersList().stream().anyMatch(wanted.getAbsentBrokersList()::contains)) return false;
        var remaining=new java.util.HashMap<Integer,RemoteProto.MetadataPartitionExpectation>();
        for(var p:wanted.getPartitionsList()) if(remaining.put(p.getPartition(),p)!=null) return false;
        for(var p:actual.getPartitionsList()) {
            var expected=remaining.remove(p.getPartition());
            if(expected==null || !p.hasErrorCode() || !p.hasLeader() || p.getLeader()< -1 || p.getErrorCode()!=expected.getErrorCode() || expected.hasLeader() && p.getLeader()!=expected.getLeader() || !validBrokerIds(p.getReplicasList()) || !validBrokerIds(p.getOfflineReplicasList()) || !p.getReplicasList().containsAll(expected.getRequiredReplicasList()) || !p.getOfflineReplicasList().containsAll(expected.getRequiredOfflineReplicasList())) return false;
        }
        return remaining.isEmpty();
    }
    private static boolean validBrokerIds(java.util.List<Integer> ids) {return ids.size()<=256 && ids.stream().allMatch(i->i>=0) && new HashSet<>(ids).size()==ids.size();}


    private static boolean typedAttempt(RemoteProto.ActorProduceAttempt attempt) { return !attempt.getTopic().isEmpty() || attempt.getOutcome()==RemoteProto.ProducerAttemptOutcome.PRODUCER_ATTEMPT_OUTCOME_CLIENT_FAILURE; }
    static RemoteProto.ActorBinding binding(RemoteProto.CreateRunRequest request) {
        boolean negotiated = request.getRequiredFeaturesList().contains(FEATURE);
        var definition = request.getDefinition();
        if(!negotiated && definition.getActorWorkload().getActionsList().stream().anyMatch(a->a.hasShareCoordinatorLookup() || OverlappingInitReports.typedAction(a) || OutstandingRequestReports.typedAction(a) || a.hasControllerExchange() || ExternalNativeReports.typedAction(a) || a.hasMetadataPipeline() || a.getPollRecords().getErrorPolicyValue()!=0 || a.hasProduceKeyed() || a.hasPollProduced() || a.hasWireAcksProduce() || a.hasResolveTransaction() || a.hasSettleTransaction() || a.hasRecoverTransaction() || a.hasOpenAbandonablePoll() || a.hasResetAbandonablePoll() || a.hasWireThrottleProbe() || a.hasNativeTimedProduce() || a.hasWireBatchProduce() || a.hasCheckConsumerErrors() || a.hasCaptureLeaderEpoch() || a.hasEpochEndOffset() || a.hasOpenSubscription() || a.hasPollTopicRecords() || a.hasSetFetchPaused() || a.hasOpenDiscovery() || a.hasAwaitDiscovery() || a.hasWaitInterval() || a.hasBatchOffsetFetch() || a.hasBindGroupCoordinator() || a.hasLookupCoordinator() || a.hasInitAtCoordinator() || a.hasFailedCommit() || a.hasStageTransactionalOffset() || a.hasStableOffsetFetch() || a.hasObserveProducerIdentity() || a.hasPollRecords() || a.hasNativeListOffset() || a.hasAwaitDirectFetch() || a.hasWireMetadata() || a.hasProduceAttempt() && typedAttempt(a.getProduceAttempt()))) throw RemoteErrors.unsupportedFeatures(java.util.List.of(FEATURE));
        if (request.hasActorBinding() && !negotiated) throw RemoteErrors.unsupportedFeatures(java.util.List.of(FEATURE));
        if (!request.hasActorBinding()) {
            if(definition.hasActorWorkload() && (definition.getActorWorkload().getActionsList().stream().anyMatch(a->a.hasShareCoordinatorLookup() || OverlappingInitReports.typedAction(a) || OutstandingRequestReports.typedAction(a) || a.hasControllerExchange() || ExternalNativeReports.typedAction(a) || a.hasProduceKeyed() || a.hasPollProduced() || a.hasMetadataPipeline() || a.getPollRecords().getErrorPolicyValue()!=0 || a.hasWireAcksProduce() || a.hasResolveTransaction() || a.hasSettleTransaction() || a.hasRecoverTransaction() || a.hasOpenAbandonablePoll() || a.hasResetAbandonablePoll() || a.hasWireThrottleProbe() || a.hasNativeTimedProduce() || a.hasWireBatchProduce() || a.hasCheckConsumerErrors() || a.hasCaptureLeaderEpoch() || a.hasEpochEndOffset() || a.hasOpenSubscription() || a.hasPollTopicRecords() || a.hasSetFetchPaused() || a.hasOpenDiscovery() || a.hasAwaitDiscovery() || a.hasWaitInterval() || a.hasBatchOffsetFetch() || a.hasBindGroupCoordinator() || a.hasLookupCoordinator() || a.hasInitAtCoordinator() || a.hasFailedCommit() || a.hasStageTransactionalOffset() || a.hasStableOffsetFetch() || a.hasObserveProducerIdentity() || a.hasPollRecords() || a.hasNativeListOffset() || a.hasAwaitDirectFetch() || a.hasWireMetadata() || a.hasWirePartitionRead() && (a.getWirePartitionRead().getVersion()==16 || a.getWirePartitionRead().getVersion()==13)) || definition.getActorWorkload().getActorsList().stream().anyMatch(a->a.getRole()==RemoteProto.WorkloadActorRole.WORKLOAD_ACTOR_ROLE_MANUAL_GROUP_CONSUMER))) throw invalid("new native/wire operations require a typed actor report binding");
            if (negotiated && definition.hasActorWorkload()) throw invalid("actor binding is required");
            return null;
        }
        var binding = request.getActorBinding();
        if (!definition.hasActorWorkload() || !ID.matcher(binding.getClientProfile()).matches()
                || hasUnknown(binding) || binding.getSerializedSize() > 8192) {
            throw invalid("invalid actor binding");
        }
        var slots = definition.getActorWorkload().getInterventionCheckpointsList();
        if (binding.getInterventionsCount() != slots.size()) throw invalid("each intervention needs an explicit binding");
        for (int i = 0; i < slots.size(); i++) {
            var b = binding.getInterventions(i);
            if (!b.getCheckpoint().equals(slots.get(i)) || !b.getUnknownFields().asMap().isEmpty()) throw invalid("intervention order or identity differs");
            switch (b.getMode()) {
                case INTERVENTION_MODE_DIRECT_CONTROL -> {
                    if (!b.getActionId().isEmpty()) throw invalid("direct control has no external action");
                }
                case INTERVENTION_MODE_EXTERNAL -> {
                    if (!ID.matcher(b.getActionId()).matches()) throw invalid("external action identity required");
                }
                default -> throw invalid("unknown intervention mode");
            }
        }
        return binding;
    }

    static void receipt(RemoteProto.ActorBinding binding, String checkpoint, RemoteProto.InterventionReceipt receipt) {
        var expected = binding == null ? null : binding.getInterventionsList().stream()
                .filter(b -> b.getCheckpoint().equals(checkpoint)).findFirst().orElse(null);
        if (expected == null ? receipt != null : receipt == null || !receipt.hasBinding()
                || !expected.equals(receipt.getBinding()) || hasUnknown(receipt)) {
            throw invalid("intervention receipt must match the bound checkpoint");
        }
    }

    static void report(RemoteProto.ActorWorkload workload, RemoteProto.ActorCompletionReport report) {
        if (report == null || report.getSerializedSize() > MAX_REPORT_BYTES || hasUnknown(report)) {
            throw invalid("actor report missing, unknown or exceeds the report bound");
        }
        if (report.getCompletedActionsCount() != workload.getActionsCount()) throw invalid("incomplete actor action report");
        for (int i = 0; i < workload.getActionsCount(); i++) {
            if (report.getCompletedActions(i) != i + 1) throw invalid("actor action ordinal differs");
        }
        Set<String> actors = new HashSet<>();
        workload.getActorsList().forEach(a -> actors.add(a.getId()));
        for (var observation : report.getActorsList()) {
            if (!actors.remove(observation.getActor())) throw invalid("unknown or duplicate actor report");
            CoordinatorReports.validate(workload,observation);
            ConsumerErrorReports.validate(workload,observation);
            ResetPollReports.validate(workload,observation);
            ThrottleReports.validate(workload,observation);
            OutstandingRequestReports.validate(workload,observation);
            ShareCoordinatorReports.validate(workload,observation);
            OverlappingInitReports.validate(workload,observation);
            OffsetDepartureReports.validate(workload,observation);
            ControllerReports.validate(workload,observation);
            ExternalNativeReports.validate(workload,observation);
            MetadataPipelineReports.validate(workload,observation);
            WireAcksReports.validate(workload,observation);
            BatchProduceReports.validate(workload,observation);
            LeaderEpochReports.validate(workload,observation);
            TopicPollReports.validate(workload,observation);
            TopicLifecycleReports.validate(workload,observation);
            BatchOffsetReports.validate(workload,observation);
            var failedCommits=new java.util.HashMap<Integer,RemoteProto.ActorFailedCommit>();
            for(int i=0;i<workload.getActionsCount();i++) { var a=workload.getActions(i); if(a.hasFailedCommit() && a.getFailedCommit().getActor().equals(observation.getActor())) failedCommits.put(i+1,a.getFailedCommit()); }
            for(var refusal:observation.getFailedCommitsList()) {
                var expected=failedCommits.remove(refusal.getActionOrdinal());
                if(expected==null || expected.hasExpectedError() && (!refusal.hasKafkaErrorCode() || refusal.getKafkaErrorCode()!=expected.getExpectedError()) || refusal.getError().isBlank() || !refusal.hasReturnedBeforeDeadline() || !refusal.getReturnedBeforeDeadline() || refusal.hasKafkaErrorCode() && (refusal.getKafkaErrorCode()<=0 || refusal.getKafkaErrorCode()>Short.MAX_VALUE)) throw invalid("invalid native commit refusal observation");
            }
            if(!failedCommits.isEmpty()) throw invalid("missing native commit refusal observations");
            var ready=new java.util.HashSet<Integer>();
            for(int i=0;i<workload.getActionsCount();i++) {var a=workload.getActions(i); if(a.hasAwaitDirectFetch() && a.getAwaitDirectFetch().getActor().equals(observation.getActor())) ready.add(i+1);}
            for(var r:observation.getFetchStartsList()) if(!ready.remove(r.getActionOrdinal()) || !r.hasWritten() || !r.getWritten() || r.getPollCalls()<=0) throw invalid("invalid first Fetch readiness observation");
            if(!ready.isEmpty()) throw invalid("missing first Fetch readiness observation");
            var metadata=new java.util.LinkedHashMap<Integer,RemoteProto.ActorWireMetadata>();
            for(int i=0;i<workload.getActionsCount();i++) { var a=workload.getActions(i); if(a.hasWireMetadata() && a.getWireMetadata().getActor().equals(observation.getActor())) metadata.put(i+1,a.getWireMetadata()); }
            for(var m:observation.getWireMetadataList()) {
                var expected=metadata.remove(m.getActionOrdinal());
                if(expected==null || !metadataMatches(expected,m)) throw invalid("exact Metadata result differs");
            }
            if(!metadata.isEmpty()) throw invalid("missing exact Metadata observations");
            var expectedAttempts=new java.util.LinkedHashMap<Integer,RemoteProto.ActorProduceAttempt>();
            for(int i=0;i<workload.getActionsCount();i++) {
                var a=workload.getActions(i);
                if(a.hasProduceAttempt() && typedAttempt(a.getProduceAttempt()) && a.getProduceAttempt().getActor().equals(observation.getActor())) expectedAttempts.put(i+1,a.getProduceAttempt());
            }
            for(var actual:observation.getProduceAttemptsList()) {
                var wanted=expectedAttempts.remove(actual.getActionOrdinal());
                if(wanted==null || !actual.hasSucceeded() || !actual.getTopic().equals(wanted.getTopic().isEmpty()?workload.getTopic():wanted.getTopic()) || actual.getPartition()!=wanted.getRecord().getPartition().getFixed() || actual.getSucceeded()!=actual.getError().isEmpty() || actual.hasKafkaErrorCode() && (actual.getSucceeded() || actual.getKafkaErrorCode()<=0 || actual.getKafkaErrorCode()>Short.MAX_VALUE)) throw invalid("invalid native Produce attempt observation");
                boolean valid=switch(wanted.getOutcome()) {
                    case PRODUCER_ATTEMPT_OUTCOME_SUCCESS -> actual.getSucceeded() && !actual.getNativeCallback();
                    case PRODUCER_ATTEMPT_OUTCOME_CLIENT_FAILURE -> !actual.getSucceeded() && actual.getNativeCallback();
                    case PRODUCER_ATTEMPT_OUTCOME_FAILURE -> !actual.getSucceeded() && !actual.getNativeCallback();
                    case PRODUCER_ATTEMPT_OUTCOME_EITHER -> !actual.getNativeCallback();
                    case PRODUCER_ATTEMPT_OUTCOME_ERROR_CODES -> !actual.getSucceeded() && !actual.getNativeCallback() && actual.hasKafkaErrorCode() && wanted.getErrorCodesList().contains(actual.getKafkaErrorCode());
                    default -> false;
                };
                if(!valid) throw invalid("native Produce attempt outcome differs");
            }
            if(!expectedAttempts.isEmpty()) throw invalid("missing native Produce attempt observations");
            var stages=new java.util.LinkedHashMap<Integer,RemoteProto.ActorStageTransactionalOffset>();
            var stableOffsets=new java.util.LinkedHashMap<Integer,RemoteProto.ActorStableOffsetFetch>();
            for(int i=0;i<workload.getActionsCount();i++) {var a=workload.getActions(i);if(a.hasStageTransactionalOffset() && a.getStageTransactionalOffset().getTransactionActor().equals(observation.getActor()))stages.put(i+1,a.getStageTransactionalOffset());if(a.hasStableOffsetFetch() && a.getStableOffsetFetch().getActor().equals(observation.getActor()))stableOffsets.put(i+1,a.getStableOffsetFetch());}
            for(var actual:observation.getStagedOffsetsList()) {var wanted=stages.remove(actual.getActionOrdinal());if(wanted==null || !actual.getGroupActor().equals(wanted.getGroupActor()) || !actual.hasProducerId() || actual.getProducerId()<0 || !actual.hasProducerEpoch() || actual.getProducerEpoch()<0 || actual.getProducerEpoch()>Short.MAX_VALUE || !actual.hasAddOffsetsError() || actual.getAddOffsetsError()!=0 || !actual.hasTxnOffsetCommitError() || actual.getTxnOffsetCommitError()!=0)throw invalid("invalid staged transactional offset report");}
            for(var actual:observation.getStableOffsetsList()) {var wanted=stableOffsets.remove(actual.getActionOrdinal());if(wanted==null || !actual.hasTopError() || actual.getTopError()!=0 || !actual.hasPartitionError() || actual.getPartitionError()!=wanted.getPartitionError() || actual.hasOffset()!=wanted.hasOffset() || wanted.hasOffset() && actual.getOffset()!=wanted.getOffset() || actual.getAttempts()<1 || !wanted.getRetryUnstable() && actual.getAttempts()!=1)throw invalid("invalid stable offset report");}
            if(!stages.isEmpty() || !stableOffsets.isEmpty())throw invalid("missing transactional offset observations");
            var expectedNativeIdentities=new java.util.HashSet<Integer>();
            for(int i=0;i<workload.getActionsCount();i++){var a=workload.getActions(i);if(a.hasObserveProducerIdentity() && a.getObserveProducerIdentity().getActor().equals(observation.getActor()))expectedNativeIdentities.add(i+1);}
            for(var identity:observation.getNativeProducerIdentitiesList()) {
                if(!expectedNativeIdentities.remove(identity.getActionOrdinal()) || !identity.hasProducerId() || !identity.hasProducerEpoch() || identity.getProducerId()<0 || identity.getProducerEpoch()<0 || identity.getProducerEpoch()>Short.MAX_VALUE)throw invalid("invalid native producer identity observation");
            }
            if(!expectedNativeIdentities.isEmpty())throw invalid("missing native producer identity observation");
            var expectedIdentities = workload.getActionsList().stream().filter(a->a.hasWireInitProducerId() && a.getWireInitProducerId().getActor().equals(observation.getActor())).map(a->a.getWireInitProducerId().getVersion()).toList();
            if (expectedIdentities.size()!=observation.getProducerIdentitiesCount()) throw invalid("missing or extra producer identity observation");
            for (int i=0;i<expectedIdentities.size();i++) {
                var identity=observation.getProducerIdentities(i);
                if(identity.getProducerId()<0 || identity.getVersion()!=expectedIdentities.get(i)) throw invalid("invalid producer identity observation");
            }
            var expectedCreations = new java.util.LinkedHashMap<Integer,java.util.Map<String,Integer>>();
            var adminExchanges=new java.util.HashMap<Integer,RemoteProto.ActorTopicAdmin>();
            for(int i=0;i<workload.getActionsCount();i++) {
                var action=workload.getActions(i); var wanted=new java.util.LinkedHashMap<String,Integer>();
                if(action.hasCreateTopics() && action.getCreateTopics().getActor().equals(observation.getActor())) action.getCreateTopics().getTopicsList().forEach(t->wanted.put(t.getTopic(),t.getExpectedError()));
                if(action.hasTopicAdmin() && action.getTopicAdmin().getActor().equals(observation.getActor())) {action.getTopicAdmin().getResourcesList().forEach(t->wanted.put(t.getTopic(),t.getExpectedError()));adminExchanges.put(i+1,action.getTopicAdmin());}
                if(!wanted.isEmpty()) expectedCreations.put(i+1,wanted);
            }
            for(var creation:observation.getTopicAdminObservationsList()) {
                var wanted=expectedCreations.remove(creation.getActionOrdinal());
                if(wanted==null || creation.getVerdictsCount()!=wanted.size()) throw invalid("missing or extra topic admin verdict");
                var exchange=adminExchanges.get(creation.getActionOrdinal());
                if(exchange==null) {
                    if(creation.hasWireVersion() || creation.getRoute()!=RemoteProto.AdminRoute.ADMIN_ROUTE_UNSPECIFIED)throw invalid("unexpected legacy admin route");
                }else if(exchange.hasVersion()!=creation.hasWireVersion() || exchange.hasVersion() && exchange.getVersion()!=creation.getWireVersion() || exchange.getRoute()!=creation.getRoute())throw invalid("topic admin route/version differs");
                for(var verdict:creation.getVerdictsList()) {
                    if(!verdict.hasErrorCode() || !java.util.Objects.equals(wanted.remove(verdict.getTopic()),verdict.getErrorCode())) throw invalid("topic admin verdict differs");
                    boolean config=exchange!=null && exchange.getOperation()==RemoteProto.TopicAdminKind.TOPIC_ADMIN_KIND_DESCRIBE_CONFIG;
                    if(config!=verdict.hasConfigValue() || config && exchange.getResourcesList().stream().noneMatch(r->r.getTopic().equals(verdict.getTopic()) && r.getConfigValue().equals(verdict.getConfigValue())))throw invalid("topic config observation differs");
                }
                if(!wanted.isEmpty()) throw invalid("missing topic admin verdict");
            }
            if(!expectedCreations.isEmpty()) throw invalid("missing topic admin observations");
            var expectedCommits = new java.util.ArrayList<Integer>();
            var expectedWindows = new java.util.ArrayList<int[]>(); int start=0,duration=0;
            for(int i=0;i<workload.getActionsCount();i++) {
                var action=workload.getActions(i);
                if(action.hasCommitConsumed() && action.getCommitConsumed().getActor().equals(observation.getActor())) expectedCommits.add(i+1);
                if(action.hasStartPollWindow() && action.getStartPollWindow().getActor().equals(observation.getActor())) { start=i+1; duration=action.getStartPollWindow().getTimeoutMillis(); }
                if(action.hasJoinPollWindow() && action.getJoinPollWindow().getActor().equals(observation.getActor())) { expectedWindows.add(new int[]{start,i+1,duration}); start=0; }
            }
            if(!expectedCommits.equals(observation.getCompletedNativeCommitsList()) || expectedWindows.size()!=observation.getPollWindowsCount()) throw invalid("missing or extra native operation report");
            for(int i=0;i<expectedWindows.size();i++) {
                var window=observation.getPollWindows(i); var expected=expectedWindows.get(i);
                if(window.getStartAction()!=expected[0] || window.getJoinAction()!=expected[1] || window.getElapsedMillis()<expected[2] || window.getElapsedMillis()>expected[2]+120000L || window.getPolls()<=0) throw invalid("incomplete native polling window");
            }
            var selectedCommits=new java.util.LinkedHashMap<Integer,RemoteProto.ActorCommitRecord>();
            for(int i=0;i<workload.getActionsCount();i++) { var a=workload.getActions(i); if(a.hasCommitRecord() && a.getCommitRecord().getActor().equals(observation.getActor())) selectedCommits.put(i+1,a.getCommitRecord()); }
            var fetches=new HashSet<Integer>();com.google.protobuf.ByteString topicId=null;
            for(var x:observation.getWireFetchesList()) {
                int i=x.getActionOrdinal();if(i<1 || i>workload.getActionsCount() || !fetches.add(i))throw invalid("invalid topic-ID Fetch ordinal");
                var a=workload.getActions(i-1).getWirePartitionRead();
                if(workload.getActions(i-1).hasWirePartitionRead() && a.getVersion()==13){TopicIncarnationReports.validateFetch(workload,report,observation,x);continue;}
                if(x.hasHighWatermark() || x.hasRecordBytes() || !x.getMatchedToken().isEmpty() || !workload.getActions(i-1).hasWirePartitionRead() || a.getVersion()!=16 || !a.getActor().equals(observation.getActor()) || !x.hasErrorCode() || x.getErrorCode()!=a.getExpectedError() || x.getPartition()!=a.getPartition() || x.getTopicId().size()!=16 || x.getTopicId().equals(com.google.protobuf.ByteString.copyFrom(new byte[16])) || topicId!=null && !topicId.equals(x.getTopicId()))throw invalid("topic-ID Fetch result differs");
                topicId=x.getTopicId();
            }
            for(int i=0;i<workload.getActionsCount();i++){var a=workload.getActions(i);if(a.hasWirePartitionRead() && (a.getWirePartitionRead().getVersion()==16 || a.getWirePartitionRead().getVersion()==13) && a.getWirePartitionRead().getActor().equals(observation.getActor()) && !fetches.contains(i+1))throw invalid("missing topic-ID Fetch result");}
            var listOffsets=new HashSet<Integer>();
            for(var x:observation.getNativeListOffsetsList()) {
                int i=x.getActionOrdinal();if(i<1 || i>workload.getActionsCount() || !listOffsets.add(i))throw invalid("invalid native ListOffsets ordinal");
                var a=workload.getActions(i-1).getNativeListOffset();
                if(!workload.getActions(i-1).hasNativeListOffset() || !a.getActor().equals(observation.getActor()) || !x.hasOffset() || x.getPartition()!=a.getPartition() || x.getOffset()!=a.getExpectedOffset())throw invalid("native ListOffsets result differs");
            }
            for(int i=0;i<workload.getActionsCount();i++) {var a=workload.getActions(i);if(a.hasNativeListOffset() && a.getNativeListOffset().getActor().equals(observation.getActor()) && !listOffsets.contains(i+1))throw invalid("missing native ListOffsets result");}
            for(var c:observation.getCommittedRecordsList()) {
                var expected=selectedCommits.remove(c.getActionOrdinal());
                if(expected==null || !c.hasOffset() || c.getPartition()!=expected.getPartition() || c.getOffset()!=expected.getOffset()) throw invalid("selected record commit differs");
                if(observation.getNativePollsList().stream().filter(p->p.getActionOrdinal()<c.getActionOrdinal()).flatMap(p->p.getRecordsList().stream()).noneMatch(r->r.getPartition()==c.getPartition() && r.getOffset()==c.getOffset())) throw invalid("commit lacks preceding consumed record evidence");
            }
            if(!selectedCommits.isEmpty()) throw invalid("missing selected record commit");
            var expectedPolls=new java.util.LinkedHashMap<Integer,RemoteProto.ActorPollNative>();
            var exactPolls=new java.util.LinkedHashMap<Integer,RemoteProto.ActorPollRecords>();
            boolean nativeConsumer=workload.getActorsList().stream().anyMatch(a->a.getId().equals(observation.getActor()) && (a.getRole()==RemoteProto.WorkloadActorRole.WORKLOAD_ACTOR_ROLE_SUBSCRIBED_CONSUMER || a.getRole()==RemoteProto.WorkloadActorRole.WORKLOAD_ACTOR_ROLE_MANUAL_GROUP_CONSUMER || a.getRole()==RemoteProto.WorkloadActorRole.WORKLOAD_ACTOR_ROLE_DIRECT_CONSUMER));
            for(int i=0;i<workload.getActionsCount();i++) {
                var action=workload.getActions(i);
                if(action.hasPollNative() && action.getPollNative().getActor().equals(observation.getActor())) expectedPolls.put(i+1,action.getPollNative());
                if(nativeConsumer && action.hasPollRecords() && action.getPollRecords().getActor().equals(observation.getActor())) exactPolls.put(i+1,action.getPollRecords());
            }
            for(var poll:observation.getNativePollsList()) {
                var expected=expectedPolls.remove(poll.getActionOrdinal()); var exact=exactPolls.remove(poll.getActionOrdinal());
                if(poll.getRecordsCount()>4096 || poll.getRecordsList().stream().anyMatch(r->r.getPartition()<0 || r.getOffset()<0)) throw invalid("invalid native poll observation");
                if(exact!=null) {
                    if(exact.getExpectedError()!=0) {
                        if(poll.getRecordsCount()!=0 || poll.getErrorsCount()==0 || poll.getKafkaErrorCodesCount()!=poll.getErrorsCount() || poll.getKafkaErrorCodesList().stream().anyMatch(c->c!=exact.getExpectedError())) throw invalid("native poll error differs");
                        continue;
                    }
                    if(!allowedExactPollErrors(exact,poll) || (!exact.getAllowTrailing() && poll.getRecordsCount()!=exact.getRecordsCount())) throw invalid("native poll count or error differs");
                    var want=exact.getRecordsList().stream().map(r->RemoteProto.ActorRecordObservation.newBuilder().setPartition(r.getPartition()).setOffset(r.getOffset()).setValue(r.getValue()).build()).collect(java.util.stream.Collectors.groupingBy(RemoteProto.ActorRecordObservation::getPartition));
                    var got=poll.getRecordsList().stream().collect(java.util.stream.Collectors.groupingBy(RemoteProto.ActorRecordObservation::getPartition));
                    if(exact.getPositionsOnly()) {
                        if(!want.keySet().equals(got.keySet()))throw invalid("poll partition differs");
                        for(var e:want.entrySet()){var actual=got.get(e.getKey());if(actual.size()!=e.getValue().size())throw invalid("poll position count differs");for(int j=0;j<actual.size();j++)if(actual.get(j).getOffset()!=e.getValue().get(j).getOffset())throw invalid("poll position differs");}
                    } else if(exact.getUnorderedValues()) {
                        if(want.size()!=1 || !want.keySet().equals(got.keySet()))throw invalid("unordered poll partition differs");
                        var expectedRecords=want.values().iterator().next();var actualRecords=got.values().iterator().next();
                        for(int j=0;j<actualRecords.size();j++)if(actualRecords.get(j).getOffset()!=expectedRecords.get(j).getOffset())throw invalid("unordered poll offset differs");
                        if(!new HashSet<>(expectedRecords.stream().map(RemoteProto.ActorRecordObservation::getValue).toList()).equals(new HashSet<>(actualRecords.stream().map(RemoteProto.ActorRecordObservation::getValue).toList())))throw invalid("unordered poll value set differs");
                    } else if(exact.getAllowTrailing()) {
                        if(!want.keySet().equals(got.keySet())) throw invalid("prefix poll partition set differs");
                        for(var e:want.entrySet()) { var actual=got.get(e.getKey()); if(actual.size()<e.getValue().size() || !actual.subList(0,e.getValue().size()).equals(e.getValue())) throw invalid("prefix poll record differs"); for(int j=1;j<actual.size();j++) if(actual.get(j).getOffset()<=actual.get(j-1).getOffset()) throw invalid("prefix poll offsets are not increasing"); }
                    } else if(!got.equals(want)) throw invalid("native poll record or per-partition order differs");
                } else {
                    if(expected==null || (!expected.getTolerateErrors() && poll.getErrorsCount()!=0)) throw invalid("invalid native poll observation");
                    if(expected.getMode()==RemoteProto.ActorPollMode.ACTOR_POLL_MODE_EMPTY_CALL && poll.getRecordsCount()!=0 || expected.getMode()==RemoteProto.ActorPollMode.ACTOR_POLL_MODE_NONEMPTY && poll.getRecordsCount()==0 || expected.getMode()==RemoteProto.ActorPollMode.ACTOR_POLL_MODE_CONTAINS_VALUE && poll.getRecordsList().stream().noneMatch(r->r.getValue().equals(expected.getValue()))) throw invalid("native poll did not meet its expectation");
                }
            }
            if(!expectedPolls.isEmpty() || !exactPolls.isEmpty()) throw invalid("missing native poll observations");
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
        TransactionResolutionReports.validate(workload,report);
        if (!actors.isEmpty()) throw invalid("missing actor observations");
        KeyedReports.validate(workload,report);
        CoordinatorReports.validateBindings(workload,report);
        for (var c : report.getCoordinatorsList()) {
            if (c.getWitness().isBlank() || c.getGroup().isBlank() || c.getNode() < 0) throw invalid("invalid coordinator observation");
        }
        for (var log : report.getLogsList()) if (log.getWitness().isBlank()) throw invalid("missing log witness reference");
    }

    static boolean allowedExactPollErrors(RemoteProto.ActorPollRecords exact,RemoteProto.ActorNativePollObservation poll){
        if(poll.getErrorsCount()>4096 || poll.getKafkaErrorCodesCount()!=poll.getErrorsCount() || poll.getErrorsList().stream().anyMatch(String::isBlank))return false;
        return switch(exact.getErrorPolicy()){
            case POLL_ERROR_POLICY_UNSPECIFIED -> poll.getErrorsCount()==0;
            case POLL_ERROR_POLICY_DATA_LOSS_ONLY -> poll.getKafkaErrorCodesList().stream().allMatch(c->c==-2);
            case POLL_ERROR_POLICY_ANY -> poll.getKafkaErrorCodesList().stream().allMatch(c->c==-2 || c==-1 || c>0 && c<=Short.MAX_VALUE);
            default -> false;
        };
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
