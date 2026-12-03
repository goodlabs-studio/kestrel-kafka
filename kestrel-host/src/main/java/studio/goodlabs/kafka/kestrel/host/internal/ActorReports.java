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

    static RemoteProto.ActorBinding binding(RemoteProto.CreateRunRequest request) {
        boolean negotiated = request.getRequiredFeaturesList().contains(FEATURE);
        var definition = request.getDefinition();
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
