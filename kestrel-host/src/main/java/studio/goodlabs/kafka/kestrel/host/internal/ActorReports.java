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

    private static boolean typedAttempt(RemoteProto.ActorProduceAttempt attempt) { return !attempt.getTopic().isEmpty() || attempt.getOutcome()==RemoteProto.ProducerAttemptOutcome.PRODUCER_ATTEMPT_OUTCOME_CLIENT_FAILURE; }
    static RemoteProto.ActorBinding binding(RemoteProto.CreateRunRequest request) {
        boolean negotiated = request.getRequiredFeaturesList().contains(FEATURE);
        var definition = request.getDefinition();
        if(!negotiated && definition.getActorWorkload().getActionsList().stream().anyMatch(a->a.hasProduceAttempt() && typedAttempt(a.getProduceAttempt()))) throw RemoteErrors.unsupportedFeatures(java.util.List.of(FEATURE));
        if (request.hasActorBinding() && !negotiated) throw RemoteErrors.unsupportedFeatures(java.util.List.of(FEATURE));
        if (!request.hasActorBinding()) {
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
            var expectedIdentities = workload.getActionsList().stream().filter(a->a.hasWireInitProducerId() && a.getWireInitProducerId().getActor().equals(observation.getActor())).map(a->a.getWireInitProducerId().getVersion()).toList();
            if (expectedIdentities.size()!=observation.getProducerIdentitiesCount()) throw invalid("missing or extra producer identity observation");
            for (int i=0;i<expectedIdentities.size();i++) {
                var identity=observation.getProducerIdentities(i);
                if(identity.getProducerId()<0 || identity.getVersion()!=expectedIdentities.get(i)) throw invalid("invalid producer identity observation");
            }
            var expectedCreations = new java.util.LinkedHashMap<Integer,java.util.Map<String,Integer>>();
            for(int i=0;i<workload.getActionsCount();i++) {
                var action=workload.getActions(i); var wanted=new java.util.LinkedHashMap<String,Integer>();
                if(action.hasCreateTopics() && action.getCreateTopics().getActor().equals(observation.getActor())) action.getCreateTopics().getTopicsList().forEach(t->wanted.put(t.getTopic(),t.getExpectedError()));
                if(action.hasTopicAdmin() && action.getTopicAdmin().getActor().equals(observation.getActor())) action.getTopicAdmin().getResourcesList().forEach(t->wanted.put(t.getTopic(),t.getExpectedError()));
                if(!wanted.isEmpty()) expectedCreations.put(i+1,wanted);
            }
            for(var creation:observation.getTopicAdminObservationsList()) {
                var wanted=expectedCreations.remove(creation.getActionOrdinal());
                if(wanted==null || creation.getVerdictsCount()!=wanted.size()) throw invalid("missing or extra topic admin verdict");
                for(var verdict:creation.getVerdictsList()) if(!verdict.hasErrorCode() || !java.util.Objects.equals(wanted.remove(verdict.getTopic()),verdict.getErrorCode())) throw invalid("topic admin verdict differs");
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
            var expectedPolls=new java.util.LinkedHashMap<Integer,RemoteProto.ActorPollNative>();
            var exactPolls=new java.util.LinkedHashMap<Integer,RemoteProto.ActorPollRecords>();
            boolean subscribed=workload.getActorsList().stream().anyMatch(a->a.getId().equals(observation.getActor()) && a.getRole()==RemoteProto.WorkloadActorRole.WORKLOAD_ACTOR_ROLE_SUBSCRIBED_CONSUMER);
            for(int i=0;i<workload.getActionsCount();i++) {
                var action=workload.getActions(i);
                if(action.hasPollNative() && action.getPollNative().getActor().equals(observation.getActor())) expectedPolls.put(i+1,action.getPollNative());
                if(subscribed && action.hasPollRecords() && action.getPollRecords().getActor().equals(observation.getActor())) exactPolls.put(i+1,action.getPollRecords());
            }
            for(var poll:observation.getNativePollsList()) {
                var expected=expectedPolls.remove(poll.getActionOrdinal()); var exact=exactPolls.remove(poll.getActionOrdinal());
                if(poll.getRecordsList().stream().anyMatch(r->r.getPartition()<0 || r.getOffset()<0)) throw invalid("invalid native poll observation");
                if(exact!=null) {
                    if(poll.getErrorsCount()!=0 || poll.getRecordsCount()!=exact.getRecordsCount()) throw invalid("subscription poll count or error differs");
                    var want=exact.getRecordsList().stream().map(r->RemoteProto.ActorRecordObservation.newBuilder().setPartition(r.getPartition()).setOffset(r.getOffset()).setValue(r.getValue()).build()).collect(java.util.stream.Collectors.groupingBy(RemoteProto.ActorRecordObservation::getPartition));
                    var got=poll.getRecordsList().stream().collect(java.util.stream.Collectors.groupingBy(RemoteProto.ActorRecordObservation::getPartition));
                    if(!got.equals(want)) throw invalid("subscription poll record or per-partition order differs");
                } else {
                    if(expected==null || (!expected.getTolerateErrors() && poll.getErrorsCount()!=0)) throw invalid("invalid native poll observation");
                    if(expected.getMode()==RemoteProto.ActorPollMode.ACTOR_POLL_MODE_NONEMPTY && poll.getRecordsCount()==0 || expected.getMode()==RemoteProto.ActorPollMode.ACTOR_POLL_MODE_CONTAINS_VALUE && poll.getRecordsList().stream().noneMatch(r->r.getValue().equals(expected.getValue()))) throw invalid("native poll did not meet its expectation");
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
        if (!actors.isEmpty()) throw invalid("missing actor observations");
        for (var c : report.getCoordinatorsList()) {
            if (c.getWitness().isBlank() || c.getGroup().isBlank() || c.getNode() < 0) throw invalid("invalid coordinator observation");
        }
        for (var log : report.getLogsList()) if (log.getWitness().isBlank()) throw invalid("missing log witness reference");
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
