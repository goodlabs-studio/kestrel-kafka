// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import static studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.*;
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
                .filter(entry -> features.containsAll(ScenarioFeatureRequirements.of(entry.scenario(), entry.actorWorkload())))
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
        var definition = definition(entry);
        var required = ScenarioFeatureRequirements.of(entry.scenario(), entry.actorWorkload());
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
    private static ParameterDecl.Builder parameter(Fragment.Parameter parameter) {
        var b=ParameterDecl.newBuilder().setName(parameter.name());
        if(parameter.type()==Fragment.Type.STRING) b.setType(ParameterType.PARAMETER_TYPE_STRING).setPattern(parameter.pattern().orElseThrow().pattern());
        else b.setType(ParameterType.PARAMETER_TYPE_INTEGER).setMin(parameter.min().orElseThrow()).setMax(parameter.max().orElseThrow());
        parameter.defaultValue().ifPresent(b::setDefaultValue);
        return b;
    }

    /** Largest descriptor snapshot returned; a larger one is refused RESOURCE_EXHAUSTED, never truncated or filtered. */
    static final int MAX_DESCRIPTOR_BYTES = 2 * 1024 * 1024;

    private static CatalogueDescriptor descriptor(Catalogue.Descriptor d) {
        var b = CatalogueDescriptor.newBuilder().setId(d.reference().id()).setRevision(d.reference().revision())
                .setDescription(d.description()).setWorkloadForm(CatalogueWorkloadForm.valueOf("CATALOGUE_WORKLOAD_FORM_" + d.workloadForm().name()));
        d.parameters().forEach(p -> b.addParameters(parameter(p)));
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

    /** A closed projection of the supported catalogue vocabulary, not a general serializer of arbitrary Java scenarios. */
    static ScenarioDefinition definition(Catalogue.Entry entry) {
        var portable=entry.definition(); var s=portable.scenario(); var cluster=s.cluster(); var release=cluster.target().release();
        var d=ScenarioDefinition.newBuilder().setSchemaVersion(1).setName(entry.id()).setRevision(entry.revision())
                .setDeadlineMillis(Math.toIntExact(s.deadline().toMillis())).setExternalWorkload(portable.externalWorkload());
        var c=ClusterSpec.newBuilder().setBrokers(cluster.brokers()).setKafkaRelease(KafkaRelease.newBuilder().setMajor(release.major()).setMinor(release.minor())).putAllBrokerSettings(cluster.target().brokerSettings());
        for(var topic:cluster.topics()) c.addTopics(TopicSpec.newBuilder().setName(topic.name()).setPartitions(topic.partitions()).putAllConfigs(topic.configs()));
        if(cluster.autoCreation().enabled())c.setTopicAutoCreation(TopicAutoCreation.newBuilder().setEnabled(true).setPartitions(cluster.autoCreation().partitions()));
        d.setCluster(c);
        for(var parameter:entry.parameters()) d.addParameters(parameter(parameter));
        d.putAllArguments(entry.arguments());
        for(var step:s.steps()) d.addSteps(step(step));
        for(var assertion:s.assertions()) d.addAssertions(assertion(assertion));
        portable.actorWorkload().ifPresent(plan->d.setActorWorkload(RemoteActorWorkloads.encode(plan)));
        s.requirements().stream().map(r->r.id().value()).sorted().forEach(d::addStatedCapabilityIds);
        return d.build();
    }
    private static CompatibilityRequirementSpec requirement(studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityRequirement requirement) {
        var b = CompatibilityRequirementSpec.newBuilder();
        if (requirement instanceof studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityRequirement.ApiVersions api) {
            b.setApiVersions(ApiVersionsRequirement.newBuilder().setApiKey(api.api().value()).setMin(api.accepted().min()).setMax(api.accepted().max()));
        } else if (requirement instanceof studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityRequirement.Feature feature) {
            var f = FeatureRequirement.newBuilder().setFeature(feature.feature().value());
            switch (feature.required()) {
                case ENABLED -> f.setState(FeatureRequirementState.FEATURE_REQUIREMENT_STATE_ENABLED);
                case DISABLED -> f.setState(FeatureRequirementState.FEATURE_REQUIREMENT_STATE_DISABLED);
                case ABSENT -> f.setState(FeatureRequirementState.FEATURE_REQUIREMENT_STATE_ABSENT);
                default -> throw new IllegalArgumentException("a feature requirement on an unknown state cannot be encoded");
            }
            feature.minLevel().ifPresent(f::setMinLevel);
            b.setFeature(f);
        } else if (requirement instanceof studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityRequirement.ClientMode mode) {
            b.setClientMode(ClientModeRequirement.newBuilder().setMode(mode.mode().value()));
        } else throw new IllegalArgumentException("unsupported compatibility requirement " + requirement);
        return b.build();
    }

    private static PremiseSpec premise(studio.goodlabs.kafka.kestrel.domain.compatibility.RuntimePremise premise) {
        if (premise instanceof studio.goodlabs.kafka.kestrel.domain.compatibility.RuntimePremise.ApiVersionObserved observed) {
            return PremiseSpec.newBuilder().setApiVersionObserved(ApiVersionObservedPremise.newBuilder().setApiKey(observed.api().value())
                    .setMin(observed.versions().min()).setMax(observed.versions().max())).build();
        }
        throw new IllegalArgumentException("unsupported runtime premise " + premise);
    }

    /**
     * The concrete wire form of an authored (composed) definition: a new name, no catalogue revision, no recipe parameters or
     * arguments. It is encoded only for the vocabulary this projection actually carries, and a definition using anything it does
     * not carry (a step or assertion outside the
     * closed vocabulary) is refused with {@link IllegalArgumentException}, never approximated or silently dropped.
     */
    static ScenarioDefinition authored(studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario portable) {
        var s = portable.scenario();
        if (s.deadline().toMillis() > Integer.MAX_VALUE) throw new IllegalArgumentException("the deadline does not fit the wire");
        var cluster = s.cluster(); var release = cluster.target().release();
        var d = ScenarioDefinition.newBuilder().setSchemaVersion(1).setName(s.name())
                .setDeadlineMillis((int) s.deadline().toMillis()).setExternalWorkload(portable.externalWorkload());
        var c = ClusterSpec.newBuilder().setBrokers(cluster.brokers()).setKafkaRelease(KafkaRelease.newBuilder()
                .setMajor(release.major()).setMinor(release.minor())).putAllBrokerSettings(cluster.target().brokerSettings());
        for (var topic : cluster.topics()) c.addTopics(TopicSpec.newBuilder().setName(topic.name()).setPartitions(topic.partitions()).putAllConfigs(topic.configs()));
        if (cluster.autoCreation().enabled()) c.setTopicAutoCreation(TopicAutoCreation.newBuilder().setEnabled(true).setPartitions(cluster.autoCreation().partitions()));
        d.setCluster(c);
        for (var requirement : s.compatibility().requirements().all()) d.addRequirements(requirement(requirement));
        s.requirements().stream().map(r -> r.id().value()).sorted().forEach(d::addStatedCapabilityIds);
        if (s.compatibility().client().declared()) {
            var client = ClientProfileSpec.newBuilder().setLibrary(s.compatibility().client().library());
            s.compatibility().client().selectedModes().stream().map(m -> m.value()).sorted().forEach(client::addModes);
            d.setClient(client);
        }
        try {
            for (var variant : s.variants()) {
                var v = VariantSpec.newBuilder().setName(variant.name());
                for (var requirement : variant.applicability().all()) v.addApplicability(requirement(requirement));
                for (var premise : variant.premises()) v.addPremises(premise(premise));
                for (var step : variant.steps()) v.addSteps(step(step));
                d.addVariants(v);
            }
            for (var step : s.steps()) d.addSteps(step(step));
            for (var assertion : s.assertions()) d.addAssertions(assertion(assertion));
        } catch (IllegalStateException outside) {
            throw new IllegalArgumentException(outside.getMessage());
        }
        portable.actorWorkload().ifPresent(plan -> d.setActorWorkload(RemoteActorWorkloads.encode(plan)));
        return d.build();
    }

    private static TopicPartitionRef partition(TopicPartition p) { return TopicPartitionRef.newBuilder().setTopic(p.topic()).setPartition(p.partition()).build(); }
    static ScenarioStep step(Step step) {
        var b=ScenarioStep.newBuilder();
        if(step instanceof Step.StartWorkload) b.setStartWorkload(StartWorkloadStep.getDefaultInstance());
        else if(step instanceof Step.AwaitWorkload) b.setAwaitWorkload(AwaitWorkloadStep.getDefaultInstance());
        else if(step instanceof Step.AwaitWorkloadCheckpoint cp) b.setAwaitWorkloadCheckpoint(AwaitWorkloadCheckpointStep.newBuilder().setName(cp.name()).setLiveControlLane(cp.mode()==Step.CheckpointMode.LIVE_CONTROL_LANE));
        else if(step instanceof Step.ResumeWorkload cp) b.setResumeWorkload(ResumeWorkloadStep.newBuilder().setName(cp.name()));
        else if(step instanceof Step.PlaceGroupAwayFromShare place) b.setPlaceGroupAwayFromShare(RemoteWitnesses.shareKey(place.key()));
        else if(step instanceof Step.PlaceTransactionCoordinator place) b.setPlaceTransactionCoordinator(PlaceTransactionCoordinatorStep.newBuilder().setTransactionalId(place.transactionalId()).setBroker(place.broker()));
        else if(step instanceof Step.PlaceGroupCoordinator place) b.setPlaceGroupCoordinator(PlaceGroupCoordinatorStep.newBuilder().setGroup(place.group()).setBroker(place.broker()));
        else if(step instanceof Step.AwaitPartitionProgress e){var x=AwaitPartitionProgressStep.newBuilder().setName(e.name()).setPriorWitness(e.priorWitness()).setPartition(partition(e.partition())).setExpectedEnd(e.expectedEnd()).setTimeoutMillis((int)e.timeout().toMillis());e.api().ifPresent(x::setApi);e.broker().ifPresent(x::setBroker);b.setAwaitPartitionProgress(x);}
        else if(step instanceof Step.AwaitConnectionRejection e) b.setAwaitConnectionRejection(AwaitConnectionRejectionStep.newBuilder().setName(e.name()).setPriorWitness(e.priorWitness()).setBroker(e.broker()).setMinimum(e.minimum()).setTimeoutMillis((int)e.timeout().toMillis()));
        else if(step instanceof Step.AwaitGroupEmpty e) b.setAwaitGroupEmpty(AwaitGroupEmptyStep.newBuilder().setName(e.name()).setPriorWitness(e.priorWitness()).setGroup(e.group()).setTimeoutMillis((int)e.timeout().toMillis()));
        else if(step instanceof Step.AwaitTransactionExpiry e) b.setAwaitTransactionExpiry(AwaitTransactionExpiryStep.newBuilder().setName(e.name()).setPriorWitness(e.priorWitness()).setTransactionalId(e.transactionalId()).setExpectedTimeoutMillis(e.expectedTimeoutMillis()).setTimeoutMillis((int)e.timeout().toMillis()));
        else if(step instanceof Step.AwaitIncrementalFetch f) {
            var w=AwaitIncrementalFetchStep.newBuilder().setBroker(f.broker()).setTimeoutMillis(Math.toIntExact(f.timeout().toMillis()));
            if(f.minimumConnections()>1)w.setMinimumConnections(f.minimumConnections());if(f.minimumForgotten()!=0)w.setMinimumForgotten(f.minimumForgotten());f.afterWitness().ifPresent(w::setAfterWitness);b.setAwaitIncrementalFetch(w);
        }
        else if(step instanceof Step.AwaitFaultMatched fault) b.setAwaitFaultMatched(AwaitFaultAppliedStep.newBuilder().setRuleId(fault.rule().value()).setTimeoutMillis((int)fault.timeout().toMillis()));
        else if(step instanceof Step.AwaitFaultApplied fault) b.setAwaitFaultApplied(AwaitFaultAppliedStep.newBuilder().setRuleId(fault.rule().value()).setTimeoutMillis(Math.toIntExact(fault.timeout().toMillis())));
        else if(step instanceof Step.PrepareObservation prepare) {
            var s=prepare.selector(); var sel=FaultSelector.newBuilder().setApiKey(s.api().value()).setOccurrence(s.occurrence().nth()).setScope(OccurrenceScope.valueOf("OCCURRENCE_SCOPE_"+s.occurrence().scope().name()));
            s.topic().ifPresent(sel::setTopic); s.partition().ifPresent(sel::setPartition); s.group().ifPresent(sel::setGroup);
            if(s.occurrence().times()!=1) sel.setOccurrenceTimes(s.occurrence().times());
            s.broker().ifPresent(sel::setBrokerId);if(s.includePending())sel.setIncludePending(true);
            b.setPrepareObservation(PrepareObservationStep.newBuilder().setRuleId(prepare.id().value()).setSelector(sel));
        }
        else if(step instanceof Step.AwaitObservation await) { var a=AwaitObservationStep.newBuilder().setRuleId(await.id().value()); await.timeout().ifPresent(t->a.setTimeoutMillis(Math.toIntExact(t.toMillis()))); b.setAwaitObservation(a); }
        else if(step instanceof Step.AwaitHold hold) {var h=AwaitHoldStep.newBuilder().setRuleId(hold.rule().value());hold.responseWithheldTimeout().ifPresent(t->h.setResponseWithheldTimeoutMillis(t.toMillis()));b.setAwaitHold(h);}
        else if(step instanceof Step.DisarmFault disarm) b.setDisarmFault(DisarmFaultStep.newBuilder().setRuleId(disarm.rule().value()));
        else if(step instanceof Step.ReleaseHold hold) { var release=ReleaseHoldStep.newBuilder().setRuleId(hold.rule().value()); hold.severCoordinatorWitness().ifPresent(release::setSeverCoordinatorWitness);hold.peerCloseTimeout().ifPresent(x->release.setPeerCloseTimeoutMillis(Math.toIntExact(x.toMillis()))); b.setReleaseHold(release); }
        else if(step instanceof Step.Mutate m) {
            var mutation=MutateStep.newBuilder();
            if(m.mutation() instanceof ClusterMutation.MoveLeader leader)
                mutation.setMoveLeader(MoveLeaderMutation.newBuilder().setPartition(partition(leader.partition())).setNewLeader(leader.newLeader().value()));
            else if(m.mutation() instanceof ClusterMutation.MoveGroupCoordinator group) {
                var move=MoveGroupCoordinatorMutation.newBuilder().setGroup(group.group());
                group.destination().ifPresent(broker->move.setBrokerId(broker.value()));
                mutation.setMoveGroupCoordinator(move);
            } else if(m.mutation() instanceof ClusterMutation.MoveTransactionCoordinator tx) {
                var move=MoveTransactionCoordinatorMutation.newBuilder().setTransactionalId(tx.transactionalId());tx.destination().ifPresent(broker->move.setBrokerId(broker.value()));mutation.setMoveTransactionCoordinator(move);
            } else if(m.mutation() instanceof ClusterMutation.CreateTopic create) {
                var topic = create.topic();
                mutation.setCreateTopic(CreateTopicMutation.newBuilder().setTopic(TopicSpec.newBuilder().setName(topic.name()).setPartitions(topic.partitions()).putAllConfigs(topic.configs())));
            } else if(m.mutation() instanceof ClusterMutation.SetBrokerAvailability set) mutation.setSetBrokerAvailability(SetBrokerAvailabilityMutation.newBuilder().setBrokerId(set.brokerId().value()).setAvailability(BrokerAvailability.valueOf("BROKER_AVAILABILITY_"+set.availability().name())));
            else if(m.mutation() instanceof ClusterMutation.AddBroker add) {var x=AddBrokerMutation.newBuilder().setNewEndpoint(add.newEndpoint());add.brokerId().ifPresent(x::setBrokerId);mutation.setAddBroker(x);}
            else if(m.mutation() instanceof ClusterMutation.RemoveBroker remove) mutation.setRemoveBroker(RemoveBrokerMutation.newBuilder().setBrokerId(remove.brokerId().value()));
            else if(m.mutation() instanceof ClusterMutation.CompactLogs) mutation.setCompactLogs(CompactLogsMutation.getDefaultInstance());
            else if(m.mutation() instanceof ClusterMutation.AdvanceLogStart advance) mutation.setAdvanceLogStart(AdvanceLogStartMutation.newBuilder().setPartition(partition(advance.partition())).setOffset(advance.offset()));
            else if(m.mutation() instanceof ClusterMutation.SetController x) mutation.setSetController(SetControllerMutation.newBuilder().setBrokerId(x.broker().value()));
            else if(m.mutation() instanceof ClusterMutation.SetControllerForwarding x) mutation.setSetControllerForwarding(SetControllerForwardingMutation.newBuilder().setEnabled(x.enabled()));
            else if(m.mutation() instanceof ClusterMutation.DeleteTopic delete) mutation.setDeleteTopic(DeleteTopicMutation.newBuilder().setTopic(delete.topic()));
            else if(m.mutation() instanceof ClusterMutation.CloseBrokerConnections close) mutation.setCloseBrokerConnections(CloseBrokerConnectionsMutation.newBuilder().setBrokerId(close.brokerId().value()));
            else throw new IllegalStateException("unsupported catalogue mutation "+m.mutation());
            if(m.timing()==Step.MutationTiming.DURING_WORKLOAD) b.setMutateDuringWorkload(mutation); else b.setMutate(mutation);
        }
        else if(step instanceof Step.Inject inject) {
            var r=inject.rule(); var s=r.selector(); var sel=FaultSelector.newBuilder().setApiKey(s.api().value()).setOccurrence(s.occurrence().nth())
                    .setScope(OccurrenceScope.valueOf("OCCURRENCE_SCOPE_"+s.occurrence().scope().name()));
            s.topic().ifPresent(sel::setTopic); s.partition().ifPresent(sel::setPartition); s.group().ifPresent(sel::setGroup);
            s.broker().ifPresent(sel::setBrokerId);
            if (s.includePending()) sel.setIncludePending(true);
            if (s.occurrence().times() != 1) sel.setOccurrenceTimes(s.occurrence().times());
            var action=FaultAction.newBuilder();
            if(r.action() instanceof RuleAction.DisconnectConnection) action.setDisconnectConnection(DisconnectConnectionAction.getDefaultInstance());
            else if(r.action() instanceof RuleAction.HoldRequest hold && hold.releaseAfter().isEmpty()) {
                var h=HoldRequestAction.newBuilder();hold.answerOnRelease().ifPresent(e->h.setAnswerOnReleaseErrorCode(e.value()));action.setHoldRequest(h);
            }
            else if(r.action() instanceof RuleAction.WithholdResponse hold && hold.releaseAfter().isEmpty() && hold.replaceWithSnapshot().isEmpty()){var out=WithholdResponseAction.newBuilder();hold.retainOnPeerClose().ifPresent(x->out.setRetainOnPeerCloseMillis(Math.toIntExact(x.toMillis())));action.setWithholdResponse(out);}
            else if(r.action() instanceof RuleAction.PatchResponse patch) {
                var patches=PatchResponseAction.newBuilder();
                for(var p:patch.patches()) {
                    var out=ResponsePatchSpec.newBuilder();
                    if(p instanceof studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.DropBroker x) out.setDropBroker(DropBrokerPatch.newBuilder().setBrokerId(x.broker()));
                    else if(p instanceof studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.SetPartitionLeader x) out.setSetPartitionLeader(SetPartitionLeaderPatch.newBuilder().setTopic(x.topic()).setPartition(x.partition()).setLeader(x.leader()));
                    else if(p instanceof studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.SetCoordinatorError x) out.setSetCoordinatorError(SetCoordinatorErrorPatch.newBuilder().setKey(x.key()).setErrorCode(x.error().value()));
                    else if(p instanceof studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.SetPartitionError x) out.setSetPartitionError(SetPartitionErrorPatch.newBuilder().setTopic(x.topic()).setPartition(x.partition()).setErrorCode(x.error().value()));
                    else if(p instanceof studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.AdvanceLeaderEpoch x) out.setAdvanceLeaderEpoch(AdvanceLeaderEpochPatch.newBuilder().setTopic(x.topic()).setPartition(x.partition()).setDelta(x.delta()));
                    else if(p instanceof studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.AppendPartitionReplicas x) out.setAppendPartitionReplicas(AppendPartitionReplicasPatch.newBuilder().setTopic(x.topic()).setPartition(x.partition()).addAllReplicas(x.replicas()));
                    else if(p instanceof studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.SetOfflineReplicas x) out.setSetOfflineReplicas(SetOfflineReplicasPatch.newBuilder().setTopic(x.topic()).setPartition(x.partition()).addAllReplicas(x.replicas()));
                    else if(p instanceof studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.SetControllerId x) out.setSetControllerId(SetControllerIdPatch.newBuilder().setBrokerId(x.broker()));
                    else if(p instanceof studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.SetTopicError x) out.setSetTopicError(SetTopicErrorPatch.newBuilder().setTopic(x.topic()).setErrorCode(x.error().value()));
                    else if(p instanceof studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.SetThrottle x) out.setSetThrottle(SetThrottlePatch.newBuilder().setMillis(x.millis()));
                    else if(p instanceof studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.SetHighWatermark x) out.setSetHighWatermark(SetHighWatermarkPatch.newBuilder().setTopic(x.topic()).setPartition(x.partition()).setOffset(x.offset()));
                    else if(p instanceof studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.SetLastStableOffset x) out.setSetLastStableOffset(SetLastStableOffsetPatch.newBuilder().setTopic(x.topic()).setPartition(x.partition()).setOffset(x.offset()));
                    else if(p instanceof studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.SetLogStartOffset x) out.setSetLogStartOffset(SetLogStartOffsetPatch.newBuilder().setTopic(x.topic()).setPartition(x.partition()).setOffset(x.offset()));
                    else if(p instanceof studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch.StripRecords x) out.setStripRecords(StripRecordsPatch.newBuilder().setTopic(x.topic()).setPartition(x.partition()));
                    else throw new IllegalStateException("unsupported catalogue patch "+p);
                    patches.addPatches(out);
                }
                action.setPatchResponse(patches);
            }
            else if(r.action() instanceof RuleAction.ReturnError error) action.setReturnError(ReturnErrorAction.newBuilder().setErrorCode(error.error().value()));
            else if(r.action() instanceof RuleAction.ReturnPartitionError error) action.setReturnPartitionError(ReturnPartitionErrorAction.newBuilder().setErrorCode(error.error().value()));
            else if(r.action() instanceof RuleAction.ApplyMutation apply && apply.mutation() instanceof ClusterMutation.MoveLeader leader)
                action.setApplyMutation(ApplyMutationAction.newBuilder().setMutation(MutateStep.newBuilder().setMoveLeader(
                        MoveLeaderMutation.newBuilder().setPartition(partition(leader.partition())).setNewLeader(leader.newLeader().value()))));
            else if(r.action() instanceof RuleAction.ApplyMutation apply && apply.mutation() instanceof ClusterMutation.MoveGroupCoordinator group) {
                var move=MoveGroupCoordinatorMutation.newBuilder().setGroup(group.group()); group.destination().ifPresent(broker->move.setBrokerId(broker.value()));
                action.setApplyMutation(ApplyMutationAction.newBuilder().setMutation(MutateStep.newBuilder().setMoveGroupCoordinator(move)));
            } else if(r.action() instanceof RuleAction.ApplyMutation apply && apply.mutation() instanceof ClusterMutation.MoveTransactionCoordinator tx) {
                var move=MoveTransactionCoordinatorMutation.newBuilder().setTransactionalId(tx.transactionalId()); tx.destination().ifPresent(broker->move.setBrokerId(broker.value()));
                action.setApplyMutation(ApplyMutationAction.newBuilder().setMutation(MutateStep.newBuilder().setMoveTransactionCoordinator(move)));
            } else throw new IllegalStateException("unsupported catalogue action "+r.action());
            b.setArm(ArmStep.newBuilder().setRule(FaultRuleSpec.newBuilder().setRuleId(r.id().value()).setSelector(sel)
                    .setPhase(RequestPhase.valueOf("REQUEST_PHASE_"+r.phase().name())).setAction(action)));
        } else if(step instanceof Step.Witness w) {
            var q=StateQuery.newBuilder(); var query=w.request().query();
            if(query instanceof studio.goodlabs.kafka.kestrel.domain.state.StateQuery.PartitionOffsets offsets) {
                var x=PartitionOffsetsQuery.newBuilder(); offsets.partitions().forEach(p->x.addPartitions(partition(p))); q.setPartitionOffsets(x);
            } else if(query instanceof studio.goodlabs.kafka.kestrel.domain.state.StateQuery.CommittedOffsets offsets) {
                var x=CommittedOffsetsQuery.newBuilder().setGroup(offsets.group()); offsets.partitions().forEach(p->x.addPartitions(partition(p))); q.setCommittedOffsets(x);
            } else if(query instanceof studio.goodlabs.kafka.kestrel.domain.state.StateQuery.ConnectionStats stats) {
                q.setConnectionStats(ConnectionStatsQuery.newBuilder().addAllBrokers(stats.brokers().stream().sorted().toList()));
            } else if(query instanceof studio.goodlabs.kafka.kestrel.domain.state.StateQuery.TransactionState txn) {
                q.setTransactionState(TransactionStateQuery.newBuilder().setTransactionalId(txn.transactionalId()));
            } else if(query instanceof studio.goodlabs.kafka.kestrel.domain.state.StateQuery.GroupState group) {
                q.setGroupState(GroupStateQuery.newBuilder().setGroup(group.group()));
            } else if(query instanceof studio.goodlabs.kafka.kestrel.domain.state.StateQuery.Topology topology) {
                q.setTopology(RemoteWitnesses.queryToWire(topology).getTopology());
            } else if(query instanceof studio.goodlabs.kafka.kestrel.domain.state.StateQuery.LogRead log) {
                q.setLog(LogReadQuery.newBuilder().setPartition(partition(log.partition())).setMaxRecords(log.maxRecords())
                        .setIsolation(ReadIsolation.valueOf("READ_ISOLATION_"+log.isolation().name())));
            } else throw new IllegalStateException("unsupported catalogue witness "+query);
            b.setWitness(WitnessStep.newBuilder().setName(w.name()).setQuery(q).setTiming(WitnessTiming.valueOf("WITNESS_TIMING_"+w.timing().name()))
                    .setMinimum(StateGuarantee.valueOf("STATE_GUARANTEE_"+w.request().minimum().name())));
        } else throw new IllegalStateException("unsupported catalogue step "+step);
        return b.build();
    }
    static ScenarioAssertion assertion(Assertion a) {
        var b=ScenarioAssertion.newBuilder();
        if(a instanceof studio.goodlabs.kafka.kestrel.domain.assertion.FaultAppliedAssertion fault) b.setFaultApplied(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.FaultAppliedAssertion.newBuilder().setRuleId(fault.rule().value()).setExactly(fault.exactly()));
        else if(a instanceof FaultApplicationWindowOracle x) b.setFaultApplicationWindow(FaultApplicationWindowAssertion.newBuilder().setRuleId(x.rule().value()).setApiKey(x.api().value()).setExactly(x.exactly()).setAfterWitness(x.afterWitness()).setThroughWitness(x.throughWitness()));
        else if(a instanceof studio.goodlabs.kafka.kestrel.domain.assertion.RequestObservedAssertion observed) {
            var request = studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.RequestObservedAssertion.newBuilder().setAtLeast(observed.atLeast());
            observed.api().ifPresent(api->request.setApiKey(api.value())); b.setRequestObserved(request);
        } else if(a instanceof CountOracle count) b.setCount(CountAssertion.newBuilder().setApiKey(count.api().value()).setTarget(CountTarget.valueOf("COUNT_TARGET_"+count.target().name())).setComparison(CountComparison.valueOf("COUNT_COMPARISON_"+count.comparison().name())).setExpected(count.expected()).setAfterWitness(count.afterWitness()).setThroughWitness(count.throughWitness()).setNamedTopic(count.namedTopic()));
        else if(a instanceof GroupChurnOracle churn) b.setGroupChurn(GroupChurnAssertion.newBuilder().setGroup(churn.group()).setTopic(churn.topic())
                .setPartitions(churn.partitions()).setRoutingStart(churn.routingStart()).setBefore(churn.before()).setAfter(churn.after())
                .setTopologyAfter(churn.topologyAfter()).setRequireRejoin(churn.requireRejoin()));
        else if(a instanceof RequestApiAllowlistOracle r) b.setRequestApiAllowlist(RequestApiAllowlistAssertion.newBuilder().setAfterWitness(r.after()).setThroughWitness(r.through()).addAllAllowedApiKeys(r.allowed().stream().map(k->(int)k.value()).toList()));
        else if(a instanceof MetadataTopologyOracle m) b.setMetadataTopology(MetadataTopologyAssertion.newBuilder().setActor(m.actor()).setActionOrdinal(m.ordinal()).setTopic(m.topic()).setWitness(m.witness()));
        else if(a instanceof LogValuesOracle log) b.setLogValues(LogValuesAssertion.newBuilder().setWitness(log.witness()).setPartition(partition(log.partition())).addAllRequired(log.required()).addAllOptionalValues(log.optionalValues().stream().sorted().toList()).setUnorderedRequired(log.unorderedRequired()));
        else if(a instanceof TransactionProtocolOracle x) b.setTransactionProtocol(TransactionProtocolAssertion.newBuilder().setTransactionalId(x.txn()).setPartition(partition(x.partition())).setGroup(x.group()).setFrom(x.from()).setTo(x.to()).setImplicit(x.implicit()).setInitial(x.initial()).setCommit(x.commit()).setOffsetCommit(x.offsetCommit()));
        else if(a instanceof GroupRecoveryOracle recovery) {
            var g=GroupRecoveryAssertion.newBuilder().setAfter(recovery.after()).setMinimumMembers(recovery.minimumMembers());
            recovery.before().ifPresent(g::setBefore);
            recovery.assigned().stream().sorted(java.util.Comparator.comparing(TopicPartition::topic).thenComparingInt(TopicPartition::partition)).forEach(tp->g.addAssigned(partition(tp)));
            b.setGroupRecovery(g);
        }
        else if(a instanceof GroupTrafficOracle traffic) {
            var g=GroupTrafficAssertion.newBuilder().setGroup(traffic.group()).setFrom(traffic.from()).setTo(traffic.to()).addAllOrder(traffic.order()).setCoordinatorChanged(traffic.coordinatorChanged()).setJoinBeforeSync(traffic.joinBeforeSync());
            for(var e:traffic.expectations()) g.addExpectations(GroupTrafficExpectation.newBuilder().setApiKey(e.api()).setMinimum(e.minimum()).setMaximum(e.maximum()).setCoordinatorWitness(e.coordinatorWitness()).setSelectCoordinator(e.selectCoordinator()).addAllErrors(e.errors().stream().sorted().toList()));
            b.setGroupTraffic(g);
        } else if(a instanceof GroupMembershipOracle membership) b.setGroupMembership(GroupMembershipAssertion.newBuilder().setGroup(membership.group()).setWitness(membership.witness()).setCount(membership.count()).setPrevious(membership.previous()).setRelation(MembershipRelation.valueOf("MEMBERSHIP_RELATION_"+membership.relation().name())).setHeartbeatAfter(membership.heartbeatAfter()));
        else if(a instanceof TransactionRequestOracle count) {
            var c=TransactionRequestAssertion.newBuilder().setApiKey(count.api().value()).setTransactionalId(count.transactionalId())
                    .setBeforeWitness(count.beforeWitness()).setMinimum(count.minimum()).setMaximum(count.maximum()).setFaultCount(count.faultCount()).setAfterWitness(count.afterWitness());
            count.commit().ifPresent(c::setCommit); count.rule().ifPresent(r->c.setRuleId(r.value())); count.faultError().ifPresent(c::setFaultError); b.setTransactionRequest(c);
        }
        else if(a instanceof CompressionRetryOracle x) b.setCompressionRetry(CompressionRetryAssertion.newBuilder().setPartition(partition(x.partition())).setBefore(x.before()).setAfter(x.after()).setCodec(x.codec()).setOldBroker(x.oldBroker()));
        else if(a instanceof TransactionPlacementOracle x)b.setTransactionPlacement(TransactionPlacementAssertion.newBuilder().setTransactionalId(x.transactionalId()).setBroker(x.broker()).setBefore(x.before()).setAfter(x.after()));
        else if(a instanceof CoordinatorPlacementOracle x)b.setGroupPlacement(GroupPlacementAssertion.newBuilder().setGroup(x.group()).setBroker(x.broker()).setBefore(x.before()).setAfter(x.after()));
        else if(a instanceof BatchOffsetFetchOracle x){var c=BatchOffsetFetchAssertion.newBuilder().setActor(x.actor()).setOrdinal(x.ordinal()).setPartition(partition(x.partition())).setBroker(x.broker()).setBefore(x.before()).setAfter(x.after()).addAllGroups(x.expected().stream().map(RemoteActorWorkloads::groupOffset).toList());x.fault().ifPresent(f->c.setFaultRuleId(f.value()));x.previousWindow().ifPresent(c::setPreviousWindow);b.setBatchOffsetFetch(c);}
        else if(a instanceof GroupBindingOracle x)b.setGroupBinding(GroupBindingAssertion.newBuilder().setActor(x.actor()).setOrdinal(x.ordinal()).setLookupActor(x.lookupActor()).setLookupOrdinal(x.lookupOrdinal()).setGroup(x.group()).setBroker(x.broker()).setBefore(x.before()).setAfter(x.after()));
        else if(a instanceof CoordinatorLookupOracle x) {
            var c=CoordinatorLookupAssertion.newBuilder().setActor(x.actor()).setActionOrdinal(x.actionOrdinal()).setBefore(x.before()).setAfter(x.after()).setKind(CoordinatorKind.valueOf("COORDINATOR_KIND_"+x.kind().name())).setVersion(x.version());
            x.expected().forEach(key->c.addKeys(CoordinatorKeyExpectation.newBuilder().setKey(key.key()).setExpectedError(key.expectedError())));x.fault().ifPresent(r->c.setFaultRuleId(r.value()));b.setCoordinatorLookup(c);
        }
        else if(a instanceof CoordinatorInitOracle x)b.setCoordinatorInit(CoordinatorInitAssertion.newBuilder().setActor(x.actor()).setActionOrdinal(x.actionOrdinal()).setBefore(x.before()).setAfter(x.after()).setLookupOrdinal(x.lookupOrdinal()).setKey(x.key()).setRoute(CoordinatorRoute.valueOf("COORDINATOR_ROUTE_"+x.route().name())).setExpectedError(x.expectedError()));
        else if(a instanceof CoordinatorMovedOracle x)b.setCoordinatorMoved(CoordinatorMovedAssertion.newBuilder().setTransactionalId(x.transactionalId()).setBefore(x.before()).setAfter(x.after()));
        else if(a instanceof TransactionCoordinatorRecoveryOracle x) b.setTransactionCoordinatorRecovery(TransactionCoordinatorRecoveryAssertion.newBuilder().setTransactionalId(x.transactionalId()).setBefore(x.before()).setMoved(x.moved()).setAfter(x.after()).setRuleId(x.rule().value()));
        else if(a instanceof CoordinatorRouteOracle x) b.setCoordinatorRoute(CoordinatorRouteAssertion.newBuilder().setKey(x.key()).setTransactional(x.transactional()).setTopology(x.topology()).setFrom(x.from()).setTo(x.to()).addAllApis(x.apis().stream().sorted().toList()));
        else if(a instanceof ControllerCreateOracle x)b.setControllerCreate(ControllerCreateAssertion.newBuilder().setActor(x.actor()).setOrdinal(x.ordinal()).setBefore(x.before()).setAfter(x.after()).setReceiving(x.receiving()).setNativeController(x.nativeController()));
        else if(a instanceof NegotiatedVersionsOracle x)b.setNegotiatedVersions(NegotiatedVersionsAssertion.newBuilder().setActor(x.actor()).setOrdinal(x.ordinal()).setBefore(x.before()).setAfter(x.after()).setApi(x.api()).setMinimumHighest(x.minimumHighest()));
        else if(a instanceof MetadataPipelineOracle x){var q=MetadataPipelineAssertion.newBuilder().setRuleId(x.rule().value()).setHead(x.head());x.bystander().ifPresent(q::setBystander);b.setMetadataPipeline(q);}
        else if(a instanceof MemberRequestOracle x)b.setMemberRequest(MemberRequestAssertion.newBuilder().setGroup(x.group()).setActor(x.actor()).setOrdinal(x.ordinal()).setApi(x.api()).setErrorCode(x.error()).setBefore(x.before()).setAfter(x.after()).setMemberWitness(x.memberWitness()).setGenerationWitness(x.generationWitness()).setJoinedWitness(x.joinedWitness()));
        else if(a instanceof HeldMemberResponseOracle x)b.setHeldMemberResponse(HeldMemberResponseAssertion.newBuilder().setGroup(x.group()).setRuleId(x.rule().value()).setActor(x.actor()).setOrdinal(x.ordinal()).setApi(x.api()).setRemover(x.remover()).setRemovalOrdinal(x.removalOrdinal()).setBefore(x.before()).setHeld(x.held()).setRemoved(x.removed()).setReleaseAfter(x.releaseAfter()).setAfter(x.after()).setReplacement(x.replacement()));
        else if(a instanceof studio.goodlabs.kafka.kestrel.domain.assertion.ProtocolProbeOracle x)b.setProtocolProbe(ProtocolProbeAssertion.newBuilder().setExchange(ProtocolProbeReports.encode(x.exchange())).setOrdinal(x.ordinal()));
        else if(a instanceof ScopedTopicOracle x)b.setScopedTopic(ScopedTopicAssertion.newBuilder().setActor(x.actor()).setOrdinal(x.ordinal()).addAllExpected(ScopedTopicReports.wire(x.expected())));
        else if(a instanceof ShareCoordinatorOracle x)b.setShareCoordinator(ShareCoordinatorAssertion.newBuilder().setActor(x.actor()).setOrdinal(x.ordinal()).setKey(RemoteWitnesses.shareKey(x.key())).setBefore(x.before()).setAfter(x.after()));
        else if(a instanceof OverlappingInitOracle x)b.setOverlappingInit(OverlappingInitAssertion.newBuilder().setRule(x.rule().value()).setTransactionalId(x.transactionalId()).setPartition(partition(x.partition())).setOldActor(x.oldActor()).setOldOrdinal(x.oldOrdinal()).setNewActor(x.newActor()).setNewOrdinal(x.newOrdinal()).setProbeOrdinal(x.probeOrdinal()).setHeld(x.held()).setInitialized(x.initialized()).setCommitted(x.committed()).setLate(x.late()).setProbed(x.probed()).setEnd(x.end()).setOldState(x.oldState()).setNewState(x.newState()));
        else if(a instanceof DepartedCommitOracle x)b.setDepartedCommit(DepartedCommitAssertion.newBuilder().setHeldRule(x.heldRule().value()).setRejectRule(x.rejectRule().value()).setOldActor(x.oldActor()).setDepartedOrdinal(x.departedOrdinal()).setFreshActor(x.freshActor()).setFetchAOrdinal(x.fetchAOrdinal()).setFetchBOrdinal(x.fetchBOrdinal()).setRejectOrdinal(x.rejectOrdinal()).setGroupA(x.groupA()).setGroupB(x.groupB()).setPartition(partition(x.partition())).setCommitted(x.committed()).setHeldWitness(x.heldWitness()).setFinalA(x.finalA()).setFinalB(x.finalB()));
        else if(a instanceof TopicIdFetchOracle x){var c=TopicIdFetchAssertion.newBuilder().setActor(x.actor()).setOrdinal(x.ordinal()).setPartition(partition(x.partition())).setSource(x.source()).setCurrent(x.current()).setBefore(x.before()).setAfter(x.after()).setErrorCode(x.error()).setRequireRecords(x.requireRecords()).setRequiredToken(x.token());x.watermark().ifPresent(c::setHighWatermark);b.setTopicIdFetch(c);}
        else if(a instanceof RawDisconnectOracle x)b.setRawDisconnect(RawDisconnectAssertion.newBuilder().setRuleId(x.rule().value()).setActor(x.actor()).setOrdinal(x.ordinal()).setPartition(partition(x.partition())).setBefore(x.before()).setCompleted(x.completed()).setAfter(x.after()).setResponseError(x.responseError()).setTimeoutMillis(x.timeoutMillis()));
        else if(a instanceof WireAcksOracle x)b.setWireAcks(WireAcksAssertion.newBuilder().setActor(x.actor()).setOrdinal(x.ordinal()).setBefore(x.before()).setAfter(x.after()).setPartition(partition(x.partition())).setBroker(x.broker()).setVersion(x.version()).setAcks(x.acks()).setUnavailable(x.unavailable()));
        else if(a instanceof TransactionResolutionOracle x){var c=TransactionResolutionAssertion.newBuilder().setActor(x.actor()).setOrdinal(x.ordinal());for(var l:x.logs())c.addLogs(ResolutionLog.newBuilder().setWitness(l.witness()).setPartition(partition(l.partition())).addAllCommitted(l.committed()).addAllUncommitted(l.uncommitted()));x.offset().ifPresent(o->c.setOffset(ResolutionOffset.newBuilder().setWitness(o.witness()).setGroup(o.group()).setPartition(partition(o.partition())).setCommittedOffset(o.committedOffset())));b.setTransactionResolution(c);}
        else if(a instanceof GroupMoveTriggerOracle x)b.setGroupMoveTrigger(GroupMoveTriggerAssertion.newBuilder().setGroup(x.group()).setApi(x.api()).setBefore(x.before()).setAfter(x.after()).setRuleId(x.rule().value()));
        else if(a instanceof TransactionClosedOracle x)b.setTransactionClosed(TransactionClosedAssertion.newBuilder().setWitness(x.witness()).setTransactionalId(x.transactionalId()));
        else if(a instanceof AppliedResponseOracle x){var c=AppliedResponseAssertion.newBuilder().setRuleId(x.rule().value()).setApiKey(x.api().value()).setPartition(partition(x.partition())).setBefore(x.before()).setAfter(x.after()).setBroker(x.broker());x.version().ifPresent(c::setVersion);b.setAppliedResponse(c);}
        else if(a instanceof BatchProduceOracle x){var c=BatchProduceAssertion.newBuilder().setActor(x.actor()).setOrdinal(x.ordinal()).setBefore(x.before()).setAfter(x.after()).setBroker(x.broker()).setVersion(x.version()).setAcks(x.acks());x.partitions().stream().sorted(java.util.Comparator.comparing(TopicPartition::topic).thenComparingInt(TopicPartition::partition)).forEach(p->c.addPartitions(partition(p)));b.setBatchProduce(c);}
        else if(a instanceof ConnectionRejectionOracle x)b.setConnectionRejection(ConnectionRejectionAssertion.newBuilder().setBefore(x.before()).setAfter(x.after()).setBroker(x.broker()).setMinimum(x.minimum()));
        else if(a instanceof FaultResultOracle x){var c=FaultResultAssertion.newBuilder().setRuleId(x.rule().value()).setApiKey(x.api().value()).setPhase(RequestPhase.valueOf("REQUEST_PHASE_"+x.phase().name()));x.partition().ifPresent(v->c.setPartition(partition(v)));x.code().ifPresent(c::setErrorCode);b.setFaultResult(c);}
        else if(a instanceof GroupResponseOracle x)b.setGroupResponse(GroupResponseAssertion.newBuilder().setGroup(x.group()).setBefore(x.before()).setAfter(x.after()).setRoute(x.route()).addAllApis(x.apis()).setErrorCode(x.error()).addAllForbiddenAfter(x.forbiddenAfter()));
        else if(a instanceof GroupOutageOracle x)b.setGroupOutage(GroupOutageAssertion.newBuilder().setGroup(x.group()).setBefore(x.before()).setExpired(x.expired()).setRoute(x.route()));
        else if(a instanceof LeaderEpochHistoryOracle x)b.setLeaderEpochHistory(LeaderEpochHistoryAssertion.newBuilder().setActor(x.actor()).setPartition(partition(x.partition())).setBeforeOrdinal(x.beforeOrdinal()).setAfterOrdinal(x.afterOrdinal()).setBefore(x.before()).setAfter(x.after()).setThrough(x.through()).setBroker(x.broker()).setRequests(x.requests()));
        else if(a instanceof FetchForgottenOracle f)b.setFetchForgotten(FetchForgottenAssertion.newBuilder().setPartition(partition(f.partition())).setBroker(f.broker()).setBefore(f.before()).setAfter(f.after()).setMinimumForgotten(f.minimumForgotten()));
        else if(a instanceof FetchSessionMoveOracle f)b.setFetchSessionMove(FetchSessionMoveAssertion.newBuilder().setPartition(partition(f.partition())).setOldBroker(f.oldBroker()).setNewBroker(f.newBroker()).setBefore(f.before()).setAfter(f.after()).setThrough(f.through()).setRuleId(f.rule().value()));
        else if(a instanceof FetchLeaderTransitionOracle x) {
            var f=FetchLeaderTransitionAssertion.newBuilder().setPartition(partition(x.partition())).setOldBroker(x.oldBroker()).setNewBroker(x.newBroker()).setBefore(x.before()).setAfter(x.after()).setRequireFreshSuccessor(x.requireFreshSuccessor()); x.heldResponse().ifPresent(r->f.setHeldResponseRuleId(r.value())); b.setFetchLeaderTransition(f);
        }
        else if(a instanceof NativeProducerIdentityOracle x) b.setNativeProducerIdentity(NativeProducerIdentityAssertion.newBuilder().setPartition(partition(x.partition())).setTransactionalId(x.transactionalId()).setActor(x.actor()).setActionOrdinal(x.actionOrdinal()).setBefore(x.before()).setAfter(x.after()).setBatchCount(x.batchCount()));
        else if(a instanceof FetchSessionWindowsOracle x) {
            var f=FetchSessionWindowsAssertion.newBuilder().setPartition(partition(x.partition())).setBroker(x.broker());
            x.windows().forEach(w->f.addWindows(FetchSessionWindowsAssertion.Window.newBuilder().setStart(w.start()).setEnd(w.end()).setMinimumConnections(w.minimumConnections())));b.setFetchSessionWindows(f);
        }
        else if(a instanceof FetchSessionOracle x) {
            var f=FetchSessionAssertion.newBuilder().setBroker(x.broker()); x.fault().ifPresent(r->f.setFaultRuleId(r.value())); x.errorCode().ifPresent(f::setErrorCode); b.setFetchSession(f);
        }
        else if(a instanceof PartitionResponseWindowOracle x) {
            var w=PartitionResponseWindowAssertion.newBuilder().setApiKey(x.api().value()).setPartition(partition(x.partition())).setBefore(x.before()).setAfter(x.after()).setCode(x.code()).setMinimum(x.minimum()).setMaximum(x.maximum());x.broker().ifPresent(w::setBroker);x.group().ifPresent(w::setGroup);b.setPartitionResponseWindow(w);
        }
        else if(a instanceof PartitionTrafficOracle x) {
            var b2=PartitionTrafficAssertion.newBuilder().setApiKey(x.api().value()).setPartition(partition(x.partition())).setBefore(x.before()).setAfter(x.after()).setMinimum(x.minimum()).setMaximum(x.maximum()).setAllAcks(x.allAcks()).setSelectBroker(x.selectBroker()).addAllRequiredCodes(x.requiredCodes().stream().sorted().toList());
            x.broker().ifPresent(b2::setBroker); b.setPartitionTraffic(b2);
        }
        else if(a instanceof ProducerReinitializationOracle x) b.setProducerReinitialization(ProducerReinitializationAssertion.newBuilder().setPartition(partition(x.partition())).setRuleId(x.rule().value()).setBefore(x.before()).setAfter(x.after()).setMaxAttempts(x.maxAttempts()).setCold(x.cold()));
        else if(a instanceof PartitionRequestWindowOracle count) b.setPartitionRequestWindow(PartitionRequestWindowAssertion.newBuilder()
                .setApiKey(count.api().value()).setPartition(partition(count.partition())).setBefore(count.before()).setAfter(count.after())
                .setMinimum(count.minimum()).setMaximum(count.maximum()));
        else if(a instanceof KeyedLogOracle x)b.setKeyedLog(KeyedLogAssertion.newBuilder().setActor(x.actor()).addAllProduceOrdinals(x.produceOrdinals()).setTopic(x.topic()).addAllLogWitnesses(x.logWitnesses()));
        else if(a instanceof BrokerLifecycleOracle x) b.setBrokerLifecycle(BrokerLifecycleAssertion.newBuilder().setPartition(partition(x.partition())).setChangedBroker(x.changedBroker()).setOldLeader(x.oldLeader()).setNewLeader(x.newLeader()).setKind(BrokerLifecycleAssertion.Kind.valueOf("KIND_"+x.kind().name())).setBefore(x.before()).setAbsent(x.absent()).setReady(x.ready()).setRecovered(x.recovered()).setTerminal(x.terminal()));
        else if(a instanceof TopologyRecoveryOracle recovery) {
            var r=TopologyRecoveryAssertion.newBuilder().setPartition(partition(recovery.partition()))
                    .setBeforeWitness(recovery.before()).setAfterWitness(recovery.after()).setTerminalWitness(recovery.terminal());
            recovery.group().ifPresent(r::setGroup); b.setTopologyRecovery(r);
        }
        else if(a instanceof OffsetCommitRetryOracle retry) b.setOffsetCommitRetry(OffsetCommitRetryAssertion.newBuilder().setRuleId(retry.rule().value()).setGroup(retry.group()).setPartition(partition(retry.partition())).setIntermediateWitness(retry.intermediate()).setAfterWitness(retry.after()));
        else if(a instanceof RetryIdentityOracle retry) {
            var r=RetryIdentityAssertion.newBuilder().setRuleId(retry.rule().value()).setPartition(partition(retry.partition())).setAfterWitness(retry.after());
            retry.appliedErrorCode().ifPresent(r::setAppliedErrorCode);
            r.setBeforeApply(retry.beforeApply()).setNonIdempotent(retry.nonIdempotent()); b.setRetryIdentity(r);
        }
        else if(a instanceof StateInvariantOracle state) {
            var s=StateInvariantAssertion.newBuilder().setName(state.name());
            for(var invariant:state.invariants()) {
                var i=StateInvariantSpec.newBuilder();
                if(invariant instanceof StateInvariant.TopicLayout layout) { var l=TopicLayoutInvariant.newBuilder().setWitness(layout.witness()).setTopic(layout.topic()); layout.partitions().ifPresent(l::setPartitions); i.setTopicLayout(l); }
                else if(invariant instanceof StateInvariant.TopicIdentityUnchanged t) i.setTopicIdentityUnchanged(TopicIdentityUnchangedInvariant.newBuilder().setBefore(t.before()).setAfter(t.after()).setTopic(t.topic()));
                else if(invariant instanceof StateInvariant.LeaderIs x) i.setLeaderIs(LeaderIsInvariant.newBuilder().setWitness(x.witness()).setPartition(partition(x.partition())).setBroker(x.broker()));
                else if(invariant instanceof StateInvariant.OpenConnections c) i.setOpenConnections(OpenConnectionsInvariant.newBuilder().setWitness(c.witness()).setBroker(c.broker()).setComparison(StateComparison.valueOf("STATE_COMPARISON_"+c.comparison().name())).setValue(c.value()));
                else if(invariant instanceof StateInvariant.EndOffset offset) i.setEndOffset(EndOffsetInvariant.newBuilder().setWitness(offset.witness()).setPartition(partition(offset.partition())).setComparison(StateComparison.valueOf("STATE_COMPARISON_"+offset.comparison().name())).setValue(offset.value()));
                else if(invariant instanceof StateInvariant.CommittedOffset offset) i.setCommittedOffset(CommittedOffsetInvariant.newBuilder().setWitness(offset.witness()).setPartition(partition(offset.partition())).setComparison(StateComparison.valueOf("STATE_COMPARISON_"+offset.comparison().name())).setValue(offset.value()));
                else if(invariant instanceof StateInvariant.CommittedAbsent absent) i.setCommittedAbsent(CommittedAbsentInvariant.newBuilder().setWitness(absent.witness()).setPartition(partition(absent.partition())));
                else throw new IllegalStateException("unsupported catalogue invariant "+invariant);
                s.addInvariants(i);
            } b.setStateInvariant(s);
        } else if(a instanceof ExactLogOracle log) {
            var x=ExactLogAssertion.newBuilder().setWitness(log.witness()).setPartition(partition(log.partition())).setExpectedStart(log.expectedStart()).setExpectedEnd(log.expectedEnd());
            for(var record:log.records()) { var r=ExpectedLogRecord.newBuilder().setOffset(record.offset()); if(record.key()!=null) r.setKey(ByteString.copyFrom(record.key())); if(record.value()!=null) r.setValue(ByteString.copyFrom(record.value())); x.addRecords(r); }
            b.setExactLog(x);
        } else if(a instanceof ReadbackOracle readback) {
            var x=ReadbackAssertion.newBuilder();
            for(var phase:readback.phases()) {
                var e=ReadbackExpectation.newBuilder().setPhase(phase.phase()).setIsolation(ReadIsolation.valueOf("READ_ISOLATION_"+phase.isolation().name()));
                for(var r:phase.records()) { var record=CatalogueExpectedRecord.newBuilder().setPartition(r.partition()).setOffset(r.offset()).setValue(r.value()); if(r.key()!=null) record.setKey(r.key()); e.addRecords(record); }
                x.addPhases(e);
            }
            b.setReadback(x);
        } else if(a instanceof studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadOracle reads) {
            b.setActorRead(ActorReadReports.assertion(reads));
        } else if(a instanceof studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireOracle wire) {
            b.setActorWire(ActorWireReports.assertion(wire));
        } else if(a instanceof TransactionVisibilityOracle v) {
            b.setTransactionVisibility(TransactionVisibilityAssertion.newBuilder().setDuring(v.during()).setAfter(v.after()).setPartition(partition(v.partition())));
        } else throw new IllegalStateException("unsupported catalogue assertion "+a);
        return b.build();
    }
}
