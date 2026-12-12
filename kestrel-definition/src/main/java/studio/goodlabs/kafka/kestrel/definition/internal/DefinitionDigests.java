// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.definition.internal;

import static studio.goodlabs.kafka.kestrel.definition.internal.CanonicalForm.*;

import java.util.ArrayList;
import java.util.List;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;

/**
 * The canonical {@code definition/v1} digest of a scenario definition, computed over the protobuf definition: the one
 * algorithm, shared by the remote host and the Java engine, so a definition has one digest wherever it is computed. A
 * published digest is an identity (a run's provenance names it); {@code DefinitionDigestGoldenTest} pins every registered
 * revision's digest.
 */
public final class DefinitionDigests {
    private DefinitionDigests() {}

    /**
     * The identity of a scenario definition (D9): every field that decides what the run does, in a fixed order, with
     * maps sorted, the order of steps and assertions kept (it is meaning), a topic list sorted like a session's, and nothing
     * that is not part of the definition. Never the serialised bytes, which differ across languages and library versions
     * and carry unknown fields. Versioned, so two versions never compare equal by accident.
     */
    public static String ofDefinition(RemoteProto.ScenarioDefinition definition) {
        return sha256("definition/v1\n" + body(definition));
    }

    public static String body(RemoteProto.ScenarioDefinition definition) {
        StringBuilder canonical = new StringBuilder();
        field(canonical, "schema", Integer.toString(definition.getSchemaVersion()));
        field(canonical, "name", definition.getName());
        clusterSpec(canonical, definition.getCluster(), out -> { }, out -> { });
        field(canonical, "deadline", Integer.toUnsignedString(definition.getDeadlineMillis()));
        // The workload union hashes as the pair it replaced: none is "no"; untyped and a typed plan are "yes" (and the plan follows).
        boolean legacy;
        switch (definition.getWorkload().getKindCase()) {
            case NONE:
                legacy = true;
                field(canonical, "external", "no");
                break;
            case UNTYPED:
                legacy = true;
                field(canonical, "external", "yes");
                break;
            case ACTOR_PLAN:
                legacy = ActionRefs.formOf(definition.getWorkload().getActorPlan()) == ActionRefs.Form.LEGACY_ORDINAL;
                field(canonical, "external", "yes");
                break;
            default:
                throw new IllegalArgumentException("the definition states no workload: use none, untyped or an actor plan");
        }
        List<String> steps = new ArrayList<>();
        for (RemoteProto.ScenarioStep step : definition.getStepsList()) {
            steps.add(canonicalStep(step));
        }
        field(canonical, "steps", framedAll(steps));
        List<String> assertions = new ArrayList<>();
        for (RemoteProto.ScenarioAssertion assertion : definition.getAssertionsList()) {
            switch (assertion.getKindCase()) {
                case FAULT_APPLIED:
                    RemoteProto.FaultAppliedAssertion applied = assertion.getFaultApplied();
                    assertions.add("fault-applied:" + framed(applied.getRuleId())
                            + (applied.hasExactly() ? Integer.toUnsignedString(applied.getExactly()) : "unset"));
                    break;
                case FAULT_APPLICATION_WINDOW:
                    assertions.add("fault-application-window:"+framed(LegacyDigestText.text(assertion.getFaultApplicationWindow(),legacy)));
                    break;
                case REQUEST_OBSERVED:
                    RemoteProto.RequestObservedAssertion observed = assertion.getRequestObserved();
                    assertions.add("request-observed:" + (observed.hasApiKey() ? Integer.toString(observed.getApiKey()) : "any") + ":"
                            + (observed.hasAtLeast() ? Integer.toUnsignedString(observed.getAtLeast()) : "unset"));
                    break;
                case COUNT:
                    assertions.add("count:" + framed(LegacyDigestText.text(assertion.getCount(),legacy)));
                    break;
                case NEVER_OBSERVED:
                    assertions.add("never-observed:" + framed(LegacyDigestText.text(assertion.getNeverObserved(),legacy)));
                    break;
                case OBSERVED_ORDER:
                    assertions.add("observed-order:" + framed(LegacyDigestText.text(assertion.getObservedOrder(),legacy)));
                    break;
                case RECOVERY:
                    assertions.add("recovery:" + framed(LegacyDigestText.text(assertion.getRecovery(),legacy)));
                    break;
                case STATE_INVARIANT:
                    assertions.add("state-invariant:" + framed(LegacyDigestText.text(assertion.getStateInvariant(),legacy)));
                    break;
                case RETRY_IDENTITY:
                    assertions.add("retry-identity:" + framed(LegacyDigestText.text(assertion.getRetryIdentity(),legacy)));
                    break;
                case EXACT_LOG:
                    var exact = assertion.getExactLog();
                    StringBuilder log = new StringBuilder("exact-log:");
                    field(log, "witness", exact.getWitness());
                    field(log, "topic", exact.getPartition().getTopic());
                    field(log, "partition", Integer.toString(exact.getPartition().getPartition()));
                    field(log, "start", exact.hasExpectedStart() ? Long.toString(exact.getExpectedStart()) : "unset");
                    field(log, "end", exact.hasExpectedEnd() ? Long.toString(exact.getExpectedEnd()) : "unset");
                    for (var record : exact.getRecordsList()) {
                        field(log, "offset", Long.toString(record.getOffset()));
                        field(log, "key", record.hasKey() ? java.util.Base64.getEncoder().encodeToString(record.getKey().toByteArray()) : "null");
                        field(log, "value", record.hasValue() ? java.util.Base64.getEncoder().encodeToString(record.getValue().toByteArray()) : "null");
                    }
                    assertions.add(log.toString());
                    break;
                case ACTOR_READ:
                    assertions.add("actor-read:" + framed(LegacyDigestText.text(assertion.getActorRead(),legacy)));
                    break;
                case CLIENT_OPERATION:
                    assertions.add("client-operation:" + framed(LegacyDigestText.text(assertion.getClientOperation(),legacy)));
                    break;
                case ACTOR_WIRE:
                    assertions.add("actor-wire:" + framed(LegacyDigestText.text(assertion.getActorWire(),legacy)));
                    break;
                case NO_LOSS:
                    assertions.add("no-loss:" + framed(LegacyDigestText.text(assertion.getNoLoss(),legacy)));
                    break;
                case NO_UNJUSTIFIED_DUPLICATES:
                    assertions.add("no-unjustified-duplicates:" + framed(LegacyDigestText.text(assertion.getNoUnjustifiedDuplicates(),legacy)));
                    break;
                case FAULT_EFFECTIVENESS:
                    assertions.add("fault-effectiveness:" + framed(LegacyDigestText.text(assertion.getFaultEffectiveness(),legacy)));
                    break;
                case GROUP_CHURN:
                    assertions.add("group-churn:" + framed(LegacyDigestText.text(assertion.getGroupChurn(),legacy)));
                    break;
                case TRANSACTION_PROTOCOL:
                    assertions.add("transaction-protocol:" + framed(LegacyDigestText.text(assertion.getTransactionProtocol(),legacy)));
                    break;
                case GROUP_TRAFFIC:
                    assertions.add("group-traffic:" + framed(LegacyDigestText.text(assertion.getGroupTraffic(),legacy)));
                    break;
                case GROUP_MEMBERSHIP:
                    assertions.add("group-membership:" + framed(LegacyDigestText.text(assertion.getGroupMembership(),legacy)));
                    break;
                case REQUEST_API_ALLOWLIST:
                    assertions.add("request-api-allowlist:" + framed(LegacyDigestText.text(assertion.getRequestApiAllowlist(),legacy)));
                    break;
                case METADATA_TOPOLOGY:
                    assertions.add("metadata-topology:" + framed(LegacyDigestText.text(assertion.getMetadataTopology(),legacy)));
                    break;
                case LOG_VALUES:
                    assertions.add("log-values:" + framed(LegacyDigestText.text(assertion.getLogValues(),legacy)));
                    break;
                case TOPOLOGY_RECOVERY:
                    assertions.add("topology-recovery:" + framed(LegacyDigestText.text(assertion.getTopologyRecovery(),legacy)));
                    break;
                case TRANSACTION_REQUEST:
                    assertions.add("transaction-request:" + framed(LegacyDigestText.text(assertion.getTransactionRequest(),legacy)));
                    break;
                case COMPRESSION_RETRY:
                    assertions.add("compression-retry:" + framed(LegacyDigestText.text(assertion.getCompressionRetry(),legacy)));
                    break;
                case GROUP_PLACEMENT:
                    assertions.add("group-placement:"+framed(LegacyDigestText.text(assertion.getGroupPlacement(),legacy)));break;
                case TRANSACTION_PLACEMENT:
                    assertions.add("transaction-placement:"+framed(LegacyDigestText.text(assertion.getTransactionPlacement(),legacy)));break;
                case PARTITIONED_OFFSET:
                    assertions.add("partitioned-offset:"+framed(LegacyDigestText.text(assertion.getPartitionedOffset(),legacy)));break;
                case BATCH_OFFSET_FETCH:
                    assertions.add("batch-offset-fetch:"+framed(LegacyDigestText.text(assertion.getBatchOffsetFetch(),legacy)));break;
                case GROUP_BINDING:
                    assertions.add("group-binding:"+framed(LegacyDigestText.text(assertion.getGroupBinding(),legacy)));break;
                case COORDINATOR_LOOKUP:
                    assertions.add("coordinator-lookup:"+framed(LegacyDigestText.text(assertion.getCoordinatorLookup(),legacy)));break;
                case COORDINATOR_INIT:
                    assertions.add("coordinator-init:"+framed(LegacyDigestText.text(assertion.getCoordinatorInit(),legacy)));break;
                case COORDINATOR_MOVED:
                    assertions.add("coordinator-moved:"+framed(LegacyDigestText.text(assertion.getCoordinatorMoved(),legacy)));break;
                case TRANSACTION_COORDINATOR_RECOVERY:
                    assertions.add("transaction-coordinator-recovery:" + framed(LegacyDigestText.text(assertion.getTransactionCoordinatorRecovery(),legacy)));
                    break;
                case COORDINATOR_ROUTE:
                    assertions.add("coordinator-route:" + framed(LegacyDigestText.text(assertion.getCoordinatorRoute(),legacy)));
                    break;
                case CONTROLLER_CREATE: assertions.add("controller-create:"+framed(LegacyDigestText.text(assertion.getControllerCreate(),legacy)));break;
                case NEGOTIATED_VERSIONS: assertions.add("negotiated-versions:"+framed(LegacyDigestText.text(assertion.getNegotiatedVersions(),legacy)));break;
                case METADATA_PIPELINE: assertions.add("metadata-pipeline:"+framed(LegacyDigestText.text(assertion.getMetadataPipeline(),legacy)));break;
                case MEMBER_REQUEST: assertions.add("member-request:"+framed(LegacyDigestText.text(assertion.getMemberRequest(),legacy)));break;
                case HELD_MEMBER_RESPONSE: assertions.add("held-member-response:"+framed(LegacyDigestText.text(assertion.getHeldMemberResponse(),legacy)));break;
                case SHARE_COORDINATOR: assertions.add("share-coordinator:"+framed(LegacyDigestText.text(assertion.getShareCoordinator(),legacy)));break;
                case OVERLAPPING_INIT: assertions.add("overlapping-init:"+framed(LegacyDigestText.text(assertion.getOverlappingInit(),legacy)));break;
                case DEPARTED_COMMIT: assertions.add("departed-commit:"+framed(LegacyDigestText.text(assertion.getDepartedCommit(),legacy)));break;
                case TOPIC_ID_FETCH: assertions.add("topic-id-fetch:"+framed(LegacyDigestText.text(assertion.getTopicIdFetch(),legacy)));break;
                case RAW_DISCONNECT: assertions.add("raw-disconnect:"+framed(LegacyDigestText.text(assertion.getRawDisconnect(),legacy)));break;
                case WIRE_ACKS: assertions.add("wire-acks:"+framed(LegacyDigestText.text(assertion.getWireAcks(),legacy)));break;
                case TRANSACTION_RESOLUTION: assertions.add("transaction-resolution:"+framed(LegacyDigestText.text(assertion.getTransactionResolution(),legacy)));break;
                case GROUP_MOVE_TRIGGER: assertions.add("group-move-trigger:"+framed(LegacyDigestText.text(assertion.getGroupMoveTrigger(),legacy)));break;
                case TRANSACTION_CLOSED: assertions.add("transaction-closed:"+framed(LegacyDigestText.text(assertion.getTransactionClosed(),legacy)));break;
                case APPLIED_RESPONSE: assertions.add("applied-response:"+framed(LegacyDigestText.text(assertion.getAppliedResponse(),legacy)));break;
                case BATCH_PRODUCE: assertions.add("batch-produce:"+framed(LegacyDigestText.text(assertion.getBatchProduce(),legacy)));break;
                case KEYED_LOG: assertions.add("keyed-log:"+framed(LegacyDigestText.text(assertion.getKeyedLog(),legacy)));break;
                case BROKER_LIFECYCLE: assertions.add("broker-lifecycle:"+framed(LegacyDigestText.text(assertion.getBrokerLifecycle(),legacy)));break;
                case CONNECTION_REJECTION: assertions.add("connection-rejection:"+framed(LegacyDigestText.text(assertion.getConnectionRejection(),legacy)));break;
                case FAULT_RESULT: assertions.add("fault-result:"+framed(LegacyDigestText.text(assertion.getFaultResult(),legacy)));break;
                case GROUP_RESPONSE: assertions.add("group-response:"+framed(LegacyDigestText.text(assertion.getGroupResponse(),legacy)));break;
                case GROUP_OUTAGE: assertions.add("group-outage:"+framed(LegacyDigestText.text(assertion.getGroupOutage(),legacy)));break;
                case LEADER_EPOCH_HISTORY:
                    assertions.add("leader-epoch-history:"+framed(LegacyDigestText.text(assertion.getLeaderEpochHistory(),legacy)));break;
                case FETCH_FORGOTTEN:
                    assertions.add("fetch-forgotten:"+framed(LegacyDigestText.text(assertion.getFetchForgotten(),legacy)));break;
                case FETCH_SESSION_MOVE:
                    assertions.add("fetch-session-move:"+framed(LegacyDigestText.text(assertion.getFetchSessionMove(),legacy)));break;
                case FETCH_LEADER_TRANSITION:
                    assertions.add("fetch-leader-transition:" + framed(LegacyDigestText.text(assertion.getFetchLeaderTransition(),legacy)));
                    break;
                case NATIVE_PRODUCER_IDENTITY:
                    assertions.add("native-producer-identity:" + framed(LegacyDigestText.text(assertion.getNativeProducerIdentity(),legacy)));
                    break;
                case FETCH_SESSION_WINDOWS:
                    assertions.add("fetch-session-windows:" + framed(LegacyDigestText.text(assertion.getFetchSessionWindows(),legacy)));
                    break;
                case FETCH_SESSION:
                    assertions.add("fetch-session:" + framed(LegacyDigestText.text(assertion.getFetchSession(),legacy)));
                    break;
                case PARTITION_RESPONSE_WINDOW:
                    assertions.add("partition-response-window:" + framed(LegacyDigestText.text(assertion.getPartitionResponseWindow(),legacy)));
                    break;
                case PARTITION_TRAFFIC:
                    assertions.add("partition-traffic:" + framed(LegacyDigestText.text(assertion.getPartitionTraffic(),legacy)));
                    break;
                case PRODUCER_REINITIALIZATION:
                    assertions.add("producer-reinitialization:" + framed(LegacyDigestText.text(assertion.getProducerReinitialization(),legacy)));
                    break;
                case PARTITION_REQUEST_WINDOW:
                    assertions.add("partition-request-window:" + framed(LegacyDigestText.text(assertion.getPartitionRequestWindow(),legacy)));
                    break;
                case GROUP_RECOVERY:
                    assertions.add("group-recovery:" + framed(LegacyDigestText.text(assertion.getGroupRecovery(),legacy)));
                    break;
                case TRANSACTION_VISIBILITY:
                    assertions.add("transaction-visibility:" + framed(LegacyDigestText.text(assertion.getTransactionVisibility(),legacy)));
                    break;
                default:
                    assertions.add("unset");
                    break;
            }
        }
        field(canonical, "assertions", framedAll(assertions));
        // No maps or unknown fields in the actor-plan vocabulary; preserve action order and oneof presence.
        if (definition.getWorkload().getKindCase() == RemoteProto.WorkloadContract.KindCase.ACTOR_PLAN)
            field(canonical,"actor-workload/v1",LegacyDigestText.text(ActorWorkloadCodec.encode(ActorWorkloadCodec.decode(definition.getWorkload().getActorPlan())),legacy));
        // A set: order and repetition are not meaning. Absent when empty, so a definition that states none keeps its digest.
        if (definition.getStatedCapabilityIdsCount() > 0)
            field(canonical, "stated-capabilities/v1", framedAll(new java.util.TreeSet<>(definition.getStatedCapabilityIdsList()).stream().toList()));
        List<String> parameters = new ArrayList<>();
        for (RemoteProto.ParameterDecl parameter : definition.getParametersList()) {
            parameters.add(canonicalParameter(parameter));
        }
        field(canonical, "parameters", framedAll(parameters));
        field(canonical, "arguments", sorted(definition.getArgumentsMap()));
        // Fragments are a set by name: the order they are declared in is not part of the meaning.
        java.util.TreeMap<String, String> fragments = new java.util.TreeMap<>();
        for (RemoteProto.FragmentDecl fragment : definition.getFragmentsList()) {
            StringBuilder one = new StringBuilder();
            List<String> declared = new ArrayList<>();
            fragment.getParametersList().forEach(parameter -> declared.add(canonicalParameter(parameter)));
            field(one, "parameters", framedAll(declared));
            List<String> body = new ArrayList<>();
            fragment.getStepsList().forEach(step -> body.add(canonicalStep(step)));
            field(one, "steps", framedAll(body));
            fragments.merge(fragment.getName(), one.toString(), (a, b) -> a + "|duplicate|" + b);
        }
        field(canonical, "fragments", sorted(fragments));
        field(canonical, "revision", definition.getRevision());
        // Variants are a set by name (a selection never depends on their order); a requirement or a premise is a set as well.
        java.util.TreeMap<String, String> variants = new java.util.TreeMap<>();
        for (RemoteProto.VariantSpec variant : definition.getVariantsList()) {
            StringBuilder one = new StringBuilder();
            field(one, "applicability", framedAll(sortedRequirements(variant.getApplicabilityList())));
            field(one, "steps", canonicalSteps(variant.getStepsList()));
            java.util.TreeSet<String> premises = new java.util.TreeSet<>();
            variant.getPremisesList().forEach(premise -> premises.add(canonicalPremise(premise)));
            field(one, "premises", framedAll(premises));
            variants.merge(variant.getName(), one.toString(), (a, b) -> a + "|duplicate|" + b);
        }
        field(canonical, "variants", sorted(variants));
        field(canonical, "requirements", framedAll(sortedRequirements(definition.getRequirementsList())));
        if (definition.hasClient()) {
            java.util.TreeSet<String> modes = new java.util.TreeSet<>(definition.getClient().getModesList());
            field(canonical, "client", framed(definition.getClient().getLibrary()) + framedAll(modes));
        } else {
            field(canonical, "client", "undeclared");
        }
        // Composition data (#525 S6), absent when there is none so every definition that has none keeps its digest. Slots are a set;
        // an action anchor is read as the id it names, whichever wire form carried it.
        if (definition.getInsertionSlotsCount() > 0) {
            java.util.TreeSet<String> slots = new java.util.TreeSet<>();
            definition.getInsertionSlotsList().forEach(slot -> slots.add(canonicalSlot(slot)));
            field(canonical, "insertion-slots/v1", framedAll(slots));
        }
        if (definition.hasLineage()) {
            field(canonical, "lineage/v1", definition.getLineage().getKind().name() + ":" + framed(definition.getLineage().getBaseDigest()));
        }
        return canonical.toString();
    }

    static String canonicalSlot(RemoteProto.InsertionSlot slot) {
        StringBuilder one = new StringBuilder();
        switch (slot.getAnchorCase()) {
            case ACTION:
                field(one, "action", framed(ActionRefs.idOf(slot.getAction().getAction()).value()) + ":" + slot.getAction().getPosition().name());
                break;
            case CHECKPOINT:
                field(one, "checkpoint", framed(slot.getCheckpoint()));
                break;
            default:
                throw new IllegalArgumentException("an insertion slot states no anchor");
        }
        var covers = slot.getCovers();
        field(one, "api-keys", framedAll(new java.util.TreeSet<>(covers.getApiKeysList()).stream().map(Integer::toUnsignedString).toList()));
        field(one, "topics", framedAll(new java.util.TreeSet<>(covers.getTopicsList())));
        field(one, "partitions", framedAll(new java.util.TreeSet<>(covers.getPartitionsList()).stream().map(Integer::toUnsignedString).toList()));
        field(one, "behaviour", (covers.getUsesExistingClient() ? "client," : "") + (covers.getOpensConnection() ? "connection," : "")
                + (covers.getConsumesTime() ? "time" : ""));
        field(one, "fixture", framed(slot.getFixture()));
        return one.toString();
    }

    private static java.util.TreeSet<String> sortedRequirements(List<RemoteProto.CompatibilityRequirementSpec> requirements) {
        java.util.TreeSet<String> all = new java.util.TreeSet<>();
        requirements.forEach(requirement -> all.add(canonicalRequirement(requirement)));
        return all;
    }

    private static String range(boolean hasApi, int api, boolean hasMin, int min, boolean hasMax, int max) {
        return (hasApi ? Integer.toString(api) : "unset") + ":" + (hasMin ? Integer.toUnsignedString(min) : "unset") + ":"
                + (hasMax ? Integer.toUnsignedString(max) : "unset");
    }

    private static String canonicalRequirement(RemoteProto.CompatibilityRequirementSpec requirement) {
        switch (requirement.getKindCase()) {
            case API_VERSIONS:
                RemoteProto.ApiVersionsRequirement api = requirement.getApiVersions();
                return "api-versions:" + range(api.hasApiKey(), api.getApiKey(), api.hasMin(), api.getMin(), api.hasMax(), api.getMax());
            case FEATURE:
                RemoteProto.FeatureRequirement feature = requirement.getFeature();
                return "feature:" + framed(feature.getFeature()) + feature.getStateValue() + ":"
                        + (feature.hasMinLevel() ? Integer.toUnsignedString(feature.getMinLevel()) : "-");
            case CLIENT_MODE:
                return "client-mode:" + framed(requirement.getClientMode().getMode());
            default:
                return "unset";
        }
    }

    private static String canonicalPremise(RemoteProto.PremiseSpec premise) {
        if (premise.getKindCase() == RemoteProto.PremiseSpec.KindCase.API_VERSION_OBSERVED) {
            RemoteProto.ApiVersionObservedPremise observed = premise.getApiVersionObserved();
            return "api-version-observed:" + range(observed.hasApiKey(), observed.getApiKey(), observed.hasMin(), observed.getMin(),
                    observed.hasMax(), observed.getMax());
        }
        return "unset";
    }

    private static String canonicalParameter(RemoteProto.ParameterDecl parameter) {
        return framed(parameter.getName()) + parameter.getTypeValue() + ":"
                + (parameter.hasPattern() ? framed(parameter.getPattern()) : "-")
                + (parameter.hasMin() ? Long.toString(parameter.getMin()) : "-") + ":"
                + (parameter.hasMax() ? Long.toString(parameter.getMax()) : "-") + ":"
                + (parameter.hasDefaultValue() ? framed(parameter.getDefaultValue()) : "-");
    }

    private static String canonicalSteps(List<RemoteProto.ScenarioStep> steps) {
        List<String> all = new ArrayList<>();
        steps.forEach(step -> all.add(canonicalStep(step)));
        return framedAll(all);
    }

    private static String canonicalCondition(RemoteProto.ScenarioCondition condition) {
        switch (condition.getKindCase()) {
            case WITNESS_ANSWERED:
                return "answered:" + framed(condition.getWitnessAnswered().getWitness());
            case PARTITION_END_AT_LEAST:
                RemoteProto.PartitionEndAtLeastCondition at = condition.getPartitionEndAtLeast();
                return "end-at-least:" + framed(at.getWitness()) + framed(at.getPartition().getTopic()) + at.getPartition().getPartition() + ":"
                        + (at.hasOffset() ? Long.toUnsignedString(at.getOffset()) : "unset");
            default:
                return "unset";
        }
    }

    /** One step, canonically; a composite includes its parts, so two definitions are equal only if every part is. */
    private static String canonicalStep(RemoteProto.ScenarioStep step) {
        StringBuilder one = new StringBuilder();
        switch (step.getKindCase()) {
            case START_WORKLOAD:
                one.append("start-workload\n");
                break;
            case AWAIT_WORKLOAD:
                one.append("await-workload\n");
                break;
            case AWAIT_WORKLOAD_CHECKPOINT:
                one.append("await-workload-checkpoint\n");
                field(one, "name", step.getAwaitWorkloadCheckpoint().getName());
                if(step.getAwaitWorkloadCheckpoint().getLiveControlLane()) field(one,"live-control-lane","true");
                break;
            case RESUME_WORKLOAD:
                one.append("resume-workload\n");
                field(one, "name", step.getResumeWorkload().getName());
                break;
            case PREPARE_OBSERVATION:
                one.append("prepare-observation\n");
                field(one, "rule", step.getPrepareObservation().getRuleId());
                selector(one, step.getPrepareObservation().getSelector());
                break;
            case AWAIT_OBSERVATION:
                one.append("await-observation\n");
                field(one, "rule", step.getAwaitObservation().getRuleId());
                if(step.getAwaitObservation().hasTimeoutMillis()) field(one,"timeout",Integer.toString(step.getAwaitObservation().getTimeoutMillis()));
                break;
            case ARM:
                RemoteProto.FaultRuleSpec rule = step.getArm().getRule();
                one.append("arm\n");
                field(one, "rule", rule.getRuleId());
                selector(one, rule.getSelector());
                field(one, "phase", Integer.toString(rule.getPhaseValue()));
                field(one, "action", actionKind(rule.getAction()));
                break;
            case PLACE_GROUP_AWAY_FROM_SHARE: one.append("place-group-away-from-share\n");field(one,"key",step.getPlaceGroupAwayFromShare().toString());break;
            case PLACE_TRANSACTION_COORDINATOR:
                one.append("place-transaction-coordinator\n");field(one,"transactional-id",step.getPlaceTransactionCoordinator().getTransactionalId());field(one,"broker",step.getPlaceTransactionCoordinator().hasBroker()?Integer.toString(step.getPlaceTransactionCoordinator().getBroker()):"unset");break;
            case PLACE_GROUP_COORDINATOR:
                one.append("place-group-coordinator\n");field(one,"group",step.getPlaceGroupCoordinator().getGroup());field(one,"broker",step.getPlaceGroupCoordinator().hasBroker()?Integer.toString(step.getPlaceGroupCoordinator().getBroker()):"unset");break;
            case AWAIT_PARTITION_PROGRESS: one.append("await-partition-progress\n");field(one,"parameters",step.getAwaitPartitionProgress().toString());break;
            case AWAIT_CONNECTION_REJECTION: one.append("await-connection-rejection\n");field(one,"parameters",step.getAwaitConnectionRejection().toString());break;
            case AWAIT_GROUP_EMPTY:
                one.append("await-group-empty\n");field(one,"name",step.getAwaitGroupEmpty().getName());field(one,"prior",step.getAwaitGroupEmpty().getPriorWitness());field(one,"group",step.getAwaitGroupEmpty().getGroup());field(one,"timeout",Integer.toString(step.getAwaitGroupEmpty().getTimeoutMillis()));break;
            case AWAIT_TRANSACTION_EXPIRY:
                one.append("await-transaction-expiry\n");
                field(one,"name",step.getAwaitTransactionExpiry().getName());
                field(one,"prior",step.getAwaitTransactionExpiry().getPriorWitness());
                field(one,"transactional-id",step.getAwaitTransactionExpiry().getTransactionalId());
                field(one,"expected-timeout",Integer.toString(step.getAwaitTransactionExpiry().getExpectedTimeoutMillis()));
                field(one,"timeout",Integer.toString(step.getAwaitTransactionExpiry().getTimeoutMillis()));
                break;
            case AWAIT_INCREMENTAL_FETCH:
                one.append("await-incremental-fetch\n");
                field(one,"broker",Integer.toString(step.getAwaitIncrementalFetch().getBroker()));
                field(one,"timeout-millis",Integer.toString(step.getAwaitIncrementalFetch().getTimeoutMillis()));
                if(step.getAwaitIncrementalFetch().hasMinimumConnections())field(one,"minimum-connections",Integer.toString(step.getAwaitIncrementalFetch().getMinimumConnections()));
                if(step.getAwaitIncrementalFetch().getMinimumForgotten()!=0)field(one,"minimum-forgotten",Integer.toString(step.getAwaitIncrementalFetch().getMinimumForgotten()));
                if(step.getAwaitIncrementalFetch().hasAfterWitness())field(one,"after-witness",step.getAwaitIncrementalFetch().getAfterWitness());
                break;
            case AWAIT_FAULT_MATCHED:
                one.append("await-fault-matched\n");field(one,"rule",step.getAwaitFaultMatched().getRuleId());field(one,"timeout-millis",Integer.toString(step.getAwaitFaultMatched().getTimeoutMillis()));break;
            case AWAIT_FAULT_APPLIED:
                one.append("await-fault-applied\n");
                field(one,"rule",step.getAwaitFaultApplied().getRuleId());
                field(one,"timeout-millis",Integer.toString(step.getAwaitFaultApplied().getTimeoutMillis()));
                break;
            case AWAIT_HOLD:
                one.append("await-hold\n");
                field(one,"rule",step.getAwaitHold().getRuleId());
                if(step.getAwaitHold().hasResponseWithheldTimeoutMillis()) field(one,"response-withheld-timeout-millis",Long.toString(step.getAwaitHold().getResponseWithheldTimeoutMillis()));
                break;
            case DISARM_FAULT:
                one.append("disarm-fault\n");
                field(one,"rule",step.getDisarmFault().getRuleId());
                break;
            case RELEASE_HOLD:
                one.append("release-hold\n");
                field(one, "rule", step.getReleaseHold().getRuleId());
                if(step.getReleaseHold().hasSeverCoordinatorWitness()) field(one,"sever-coordinator-witness",step.getReleaseHold().getSeverCoordinatorWitness());
                if(step.getReleaseHold().hasPeerCloseTimeoutMillis())field(one,"peer-close-timeout",Integer.toUnsignedString(step.getReleaseHold().getPeerCloseTimeoutMillis()));
                break;
            case PARALLEL:
                one.append("parallel\n");
                field(one, "name", step.getParallel().getName());
                field(one, "join", Integer.toString(step.getParallel().getJoinValue()));
                List<String> branches = new ArrayList<>();
                for (RemoteProto.BranchSpec branch : step.getParallel().getBranchesList()) {
                    branches.add(framed(branch.getName()) + canonicalSteps(branch.getStepsList()));
                }
                field(one, "branches", framedAll(branches));
                break;
            case CONDITIONAL:
                one.append("conditional\n");
                field(one, "name", step.getConditional().getName());
                field(one, "condition", canonicalCondition(step.getConditional().getCondition()));
                field(one, "then", canonicalSteps(step.getConditional().getThenList()));
                field(one, "otherwise", canonicalSteps(step.getConditional().getOtherwiseList()));
                break;
            case REPEAT:
                one.append("repeat\n");
                field(one, "name", step.getRepeat().getName());
                field(one, "max", Integer.toUnsignedString(step.getRepeat().getMaxIterations()));
                field(one, "until", step.getRepeat().hasUntil() ? canonicalCondition(step.getRepeat().getUntil()) : "none");
                field(one, "body", canonicalSteps(step.getRepeat().getBodyList()));
                break;
            case BARRIER:
                one.append("barrier\n");
                field(one, "name", step.getBarrier().getName());
                break;
            case AWAIT_SIGNAL:
                one.append("await-signal\n");
                field(one, "name", step.getAwaitSignal().getName());
                break;
            case INVOKE:
                one.append("invoke\n");
                field(one, "fragment", step.getInvoke().getFragment());
                field(one, "arguments", sorted(step.getInvoke().getArgumentsMap()));
                break;
            case WITNESS:
                one.append("witness\n");
                field(one, "name", step.getWitness().getName());
                field(one, "timing", Integer.toString(step.getWitness().getTimingValue()));
                List<String> partitions = new ArrayList<>();
                step.getWitness().getPartitionsList().forEach(partition -> partitions.add(framed(partition.getTopic()) + partition.getPartition()));
                java.util.Collections.sort(partitions);
                field(one, "partitions", framedAll(partitions));
                // The text form of a message is deterministic (fields in number order, maps by key, presence kept).
                field(one, "query", step.getWitness().hasQuery() ? step.getWitness().getQuery().toString() : "-");
                field(one, "minimum", Integer.toString(step.getWitness().getMinimumValue()));
                break;
            case MUTATE:
                one.append("mutate\n");
                field(one, "mutation", step.getMutate().toString());
                break;
            case MUTATE_DURING_WORKLOAD:
                one.append("mutate-during-workload\n");
                field(one, "mutation", step.getMutateDuringWorkload().toString());
                break;
            default:
                one.append("unset\n");
                break;
        }
        return one.toString();
    }

}
