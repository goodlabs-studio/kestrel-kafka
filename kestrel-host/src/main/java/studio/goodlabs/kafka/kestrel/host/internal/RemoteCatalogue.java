// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import static studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.*;
import studio.goodlabs.kafka.kestrel.definition.ScenarioFeatureRequirements;
import studio.goodlabs.kafka.kestrel.definition.internal.DefinitionEncoder;
import java.util.List;
import java.util.Map;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;
import studio.goodlabs.kafka.kestrel.domain.scenario.Steps;
import studio.goodlabs.kafka.kestrel.domain.scenario.Fragment;
import studio.goodlabs.kafka.kestrel.domain.assertion.*;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleAction;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import com.google.protobuf.ByteString;

/** Representation adapter for built-in catalogue recipes. The domain owns every step and assertion. */
final class RemoteCatalogue {
    private RemoteCatalogue() {}
    static List<CatalogueScenario> list(HostCore core, List<String> features) {
        return Catalogue.list().stream()
                .filter(entry -> core.holds() || (entry.actorWorkload().isEmpty() && !ScenarioFeatureRequirements.needsHolds(entry.scenario())))
                .filter(entry -> features.containsAll(ScenarioFeatureRequirements.of(entry.scenario(), entry.definition().workload())))
                .map(entry -> encode(core, entry, features)).toList();
    }

    static CatalogueScenario describe(HostCore core, String id, String revision, List<String> features) {
        return instantiate(core, id, revision, Map.of(), features);
    }

    static CatalogueScenario instantiate(HostCore core, String id, String revision, Map<String,String> args, List<String> features) {
        if (!Catalogue.contains(id, revision)) throw RemoteErrors.refusal(ErrorKind.ERROR_KIND_NOT_FOUND, "unknown catalogue id or revision");
        try {
            return encode(core, Catalogue.instantiate(id, revision, args), features);
        } catch (IllegalArgumentException bad) {
            throw RemoteErrors.refusal(ErrorKind.ERROR_KIND_INVALID_ARGUMENT, bad.getMessage());
        }
    }

    private static CatalogueScenario encode(HostCore core, Catalogue.Entry entry, List<String> features) {
        var definition = DefinitionEncoder.definition(entry);
        var required = ScenarioFeatureRequirements.of(entry.scenario(), entry.definition().workload());
        var validation = core.validateScenario(ValidateScenarioRequest.newBuilder().setDefinition(definition)
                .addAllRequiredFeatures(features).build());
        if (!required.equals(validation.getRequiredFeatureIdsList()))
            throw new IllegalStateException("catalogue encoding changed scenario feature requirements for " + entry.id());
        var workload = CatalogueWorkload.newBuilder().setTopic(entry.topic()).setGroup(entry.group()).setTransactionalProducer(entry.transactionalProducer()).setNonIdempotentProducer(entry.nonIdempotentProducer());
        entry.maxClientTarget().ifPresent(target -> workload.setMaxClientRelease(KafkaRelease.newBuilder().setMajor(target.release().major()).setMinor(target.release().minor())));
        for (var phase : entry.phases()) {
            var w = CataloguePhase.newBuilder().setOperation(CatalogueOperation.valueOf("CATALOGUE_OPERATION_"+phase.operation().name()))
                    .setCheckpoint(phase.checkpoint()).setTopic(phase.topic());
            for (var r : phase.records()) {
                var record = CatalogueRecordInput.newBuilder().setPartition(r.partition()).setValue(r.value());
                if (r.key()!=null) record.setKey(r.key());
                w.addRecords(record);
            }
            phase.readback().ifPresent(readback -> {
                var checks = CatalogueReadback.newBuilder().setIsolation(ReadIsolation.valueOf("READ_ISOLATION_"+readback.isolation().name())).setUseWorkloadClient(readback.useWorkloadClient());
                for (var r : readback.records()) {
                    var record = CatalogueExpectedRecord.newBuilder().setPartition(r.partition()).setOffset(r.offset()).setValue(r.value());
                    if (r.key()!=null) record.setKey(r.key());
                    checks.addRecords(record);
                }
                w.setReadback(checks);
            });
            if (phase.operation()==Catalogue.Operation.COMMIT_OFFSET || phase.operation()==Catalogue.Operation.COMMIT_OFFSET_RETRY || phase.operation()==Catalogue.Operation.COMMIT_OFFSET_EXPECT_TIMEOUT) w.setOffset(phase.offset());
            for (var offset : phase.offsets()) w.addOffsets(CatalogueOffsetCheck.newBuilder().setPartition(offset.partition()).setOffset(offset.offset()).setErrorCode(offset.errorCode()).setAbsent(offset.absent()));
            workload.addPhases(w);
        }
        var result = CatalogueScenario.newBuilder().setId(entry.id()).setRevision(entry.revision()).setDescription(entry.description())
                .setDefinition(definition).setDefinitionDigest(validation.getDefinitionDigest())
                .addAllRequiredCapabilityIds(validation.getRequiredCapabilityIdsList()).addAllRequiredFeatureIds(validation.getRequiredFeatureIdsList())
                .addAllWorkloadInstructions(entry.instructions())
                ;
        if (entry.actorWorkload().isEmpty()) result.setWorkload(workload);
        return result.build();
    }

    /** Largest descriptor snapshot returned; a larger one is refused RESOURCE_EXHAUSTED, never truncated or filtered. */
    static final int MAX_DESCRIPTOR_BYTES = 2 * 1024 * 1024;

    private static CatalogueDescriptor descriptor(Catalogue.Descriptor d) {
        var b = CatalogueDescriptor.newBuilder().setId(d.reference().id()).setRevision(d.reference().revision())
                .setDescription(d.description()).setWorkloadForm(CatalogueWorkloadForm.valueOf("CATALOGUE_WORKLOAD_FORM_" + d.workloadForm().name()));
        d.parameters().forEach(p -> b.addParameters(DefinitionEncoder.parameter(p)));
        return b.build();
    }

    /** Unbound metadata of every registered exact revision: no instantiation, feature or hold filter, no silent truncation. */
    static ListScenarioDescriptorsResponse listDescriptors() {
        var response = ListScenarioDescriptorsResponse.newBuilder();
        Catalogue.descriptors().forEach(d -> response.addDescriptors(descriptor(d)));
        if (response.build().getSerializedSize() > MAX_DESCRIPTOR_BYTES)
            throw RemoteErrors.refusal(ErrorKind.ERROR_KIND_RESOURCE_EXHAUSTED, "the descriptor snapshot exceeds " + MAX_DESCRIPTOR_BYTES + " bytes");
        return response.build();
    }

    static CatalogueDescriptor describeDescriptor(String id, String revision) {
        if (id.isBlank() || revision.isBlank() || !Catalogue.contains(id, revision))
            throw RemoteErrors.refusal(ErrorKind.ERROR_KIND_NOT_FOUND, "unknown catalogue id or revision");
        return descriptor(Catalogue.describe(new Catalogue.Reference(id, revision)));
    }

}
