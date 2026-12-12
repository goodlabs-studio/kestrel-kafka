// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import studio.goodlabs.kafka.kestrel.definition.internal.StateQueryCodec;

import studio.goodlabs.kafka.kestrel.definition.internal.ActorWorkloadCodec;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.OptionalInt;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.OptionalLong;
import java.util.function.UnaryOperator;
import studio.goodlabs.kafka.kestrel.domain.assertion.Assertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.KeyedLogOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.AssertionResult;
import studio.goodlabs.kafka.kestrel.domain.assertion.Comparison;
import studio.goodlabs.kafka.kestrel.domain.assertion.KafkaWorkloadReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import studio.goodlabs.kafka.kestrel.domain.assertion.CountOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.FaultApplicationWindowOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.EvidenceAssertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.FaultEffectivenessOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.NeverObservedOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.NoLossOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.NoUnjustifiedDuplicatesOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.ObservedOrderOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.RecoveryOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.RetryIdentityOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.StateInvariant;
import studio.goodlabs.kafka.kestrel.domain.assertion.StateInvariantOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.TransactionVisibilityOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.GroupRecoveryOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.GroupChurnOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.LogValuesOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.GroupTrafficOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.GroupMembershipOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.GroupBindingOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.CoordinatorPlacementOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.TransactionRequestOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.PartitionRequestWindowOracle;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode;
import studio.goodlabs.kafka.kestrel.domain.assertion.FaultAppliedAssertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.RequestObservedAssertion;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ApiVersionRange;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProfile;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProtocolMode;
import studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityRequirements;
import studio.goodlabs.kafka.kestrel.domain.compatibility.FeatureId;
import studio.goodlabs.kafka.kestrel.domain.compatibility.RuntimePremise;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ScenarioCompatibility;
import studio.goodlabs.kafka.kestrel.domain.scenario.ScenarioVariant;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.outcome.StepResult;
import studio.goodlabs.kafka.kestrel.domain.scenario.Condition;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload;
import studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Fragment;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Steps;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateRequest;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;
import static studio.goodlabs.kafka.kestrel.definition.internal.MutationCodec.partitionOf;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;

/**
 * The mapping between the portable scenario definition of the remote API and the domain's {@link Scenario} and
 * {@link ScenarioOutcome} (D9). No semantics live here beyond the representation rules of the schema: nothing is
 * defaulted (an unset step, assertion, count or version is refused {@code INVALID_ARGUMENT} before anything exists), a
 * schema version this host does not know is refused {@code UNSUPPORTED}, and every kind of outcome of the domain maps to one
 * kind of the wire, which a test enforces so that a new outcome kind fails the build instead of being mapped by accident.
 */
final class RemoteScenarios {

    /** The one schema version of the definition this host knows. */
    static final int SCHEMA_VERSION = 1;

    private RemoteScenarios() {}

    /**
     * A definition decoded and checked: what to run and its identity (the definition digest), and nothing about where. It
     * needs no backend and provisions nothing, so validating one calls no backend.
     */
    record Plan(PortableScenario definition, String digest,
            Set<String> barriers, RemoteProto.DefinitionProvenance provenance, List<RemoteProto.VariantCapabilities> variantCapabilities,
            boolean readsReport) {

        Scenario scenario() { return definition.scenario(); }
        boolean externalWorkload() { return definition.hasWorkload(); }

        Optional<ActorWorkload> actorWorkload() { return definition.actorPlan(); }

        /** What the selected variant required of the backend. */
        List<String> capabilitiesOf(String variant) {
            return variantCapabilities.stream().filter(v -> v.getVariant().equals(variant)).findFirst()
                    .<List<String>>map(RemoteProto.VariantCapabilities::getRequiredCapabilityIdsList).orElse(List.of());
        }

        /** Everything a backend must provide for any variant (the scenario's own when it has none), sorted. */
        List<String> requiredCapabilityIds() {
            return provenance.getRequiredCapabilityIdsList();
        }
    }

    /**
     * Where and how a run executes, decoded and checked (#205): the backend and its options, and the endpoint settings and
     * security the cluster is opened with. The security is a write-only value of the domain; nothing keeps the wire message.
     */
    record Target(String backend, Map<String, String> options,
            studio.goodlabs.kafka.kestrel.domain.cluster.BrokerEndpoints endpoints,
            Optional<studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSecurity> security) {}

    /** A plan bound to a target: the effective scenario (the definition's with the target's cluster settings) and the creation identity. */
    record Launch(Plan plan, Target target, Scenario scenario, String fingerprint, boolean retainEvidence, RemoteProto.ActorBinding actorBinding, RemoteProto.ActorWorkload actorWorkload, String bindingDigest,
            Optional<studio.goodlabs.kafka.kestrel.api.ActorExecutorProvider.Descriptor> managed, Optional<BindingDeclarations.Decoded> bound) {

        Launch(Plan plan, Target target, Scenario scenario, String fingerprint, boolean retainEvidence, RemoteProto.ActorBinding actorBinding, RemoteProto.ActorWorkload actorWorkload, String bindingDigest) {
            this(plan, target, scenario, fingerprint, retainEvidence, actorBinding, actorWorkload, bindingDigest, Optional.empty(), Optional.empty());
        }

        Launch(Plan plan, Target target, Scenario scenario, String fingerprint, boolean retainEvidence, RemoteProto.ActorBinding actorBinding, RemoteProto.ActorWorkload actorWorkload, String bindingDigest,
                Optional<studio.goodlabs.kafka.kestrel.api.ActorExecutorProvider.Descriptor> managed) {
            this(plan, target, scenario, fingerprint, retainEvidence, actorBinding, actorWorkload, bindingDigest, managed, Optional.empty());
        }

        RemoteProto.ExecutionProvenance provenance() {
            // The backend's version is known only once the run has created its backend: HostRuns.Run adds it. The host never invents one.
            var wire = RemoteProto.ExecutionProvenance.newBuilder().setBackend(target.backend());
            // Fixed at admission and present only on a managed run; the profile is a declaration, not wire evidence.
            managed.ifPresent(descriptor -> wire.setManagedExecutor(managedExecutor(descriptor)));
            // Fixed at admission and present only on a bound run: what the consumer declared (its name and version are its own words).
            bound.ifPresent(declaration -> wire.setBinding(declaration.provenance()));
            return wire.build();
        }
    }

    /** The non-secret wire form of an installed provider's declaration. */
    static RemoteProto.ManagedExecutorDescriptor managedExecutor(studio.goodlabs.kafka.kestrel.api.ActorExecutorProvider.Descriptor descriptor) {
        var wire = RemoteProto.ManagedExecutorDescriptor.newBuilder().setReference(RemoteProto.ManagedExecutorReference.newBuilder()
                .setId(descriptor.reference().id()).setRevision(descriptor.reference().revision())).setDescription(descriptor.description());
        if (descriptor.clientProfile().declared()) {
            var profile = RemoteProto.ClientProfileSpec.newBuilder().setLibrary(descriptor.clientProfile().library());
            descriptor.clientProfile().selectedModes().stream().map(m -> m.value()).sorted().forEach(profile::addModes);
            wire.setClientProfile(profile);
        }
        return wire.build();
    }

    /**
     * Decodes and checks a target: it is required, names a backend the registry knows, and its endpoints and security are
     * valid. Nothing here calls a backend: the backend's options are the backend's to accept when the run starts, and a run
     * whose options it refuses ends {@code INVALID}.
     */
    static Target toTarget(RemoteProto.CreateRunRequest request, Set<String> backends) {
        return toTarget(request.hasTarget(), request.getTarget(), backends);
    }

    static Target toTarget(boolean present, RemoteProto.ExecutionTarget target, Set<String> backends) {
        var decoded = decodeTarget(present, target);
        if (!backends.contains(decoded.backend())) {
            throw invalid("no backend named '" + decoded.backend() + "'; available: " + backends);
        }
        return decoded;
    }

    /**
     * The target as sent, well formed but not looked up: whether the registry knows the backend is the answer of the registry, which a
     * preflight at target depth asks and reports as a refusal of the target part rather than refusing the request.
     */
    static Target decodeTarget(boolean present, RemoteProto.ExecutionTarget target) {
        if (!present) {
            throw invalid("the execution target is required: it names the backend the definition runs on (a definition never does)");
        }
        RemoteProto.ExecutionTarget wire = target;
        if (wire.getBackend().isBlank()) {
            throw invalid("the execution target names no backend");
        }
        try {
            studio.goodlabs.kafka.kestrel.domain.cluster.BrokerEndpoints endpoints = HostCore.endpoints(wire.getEndpoints());
            Optional<studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSecurity> security = wire.hasSecurity()
                    ? Optional.of(RemoteSecurity.toDomain(wire.getSecurity()))
                    : Optional.empty();
            return new Target(wire.getBackend(), new TreeMap<>(wire.getBackendOptionsMap()), endpoints, security);
        } catch (IllegalArgumentException | NullPointerException bad) {
            // The message of a security refusal never carries a secret (RemoteSecurity), and neither does any text built here.
            throw invalid("the execution target is not valid: " + bad.getMessage());
        }
    }

    /** Binds a plan to a target. The definition and the target are never changed: the effective scenario is a new value. */
    static Launch launch(RemoteProto.CreateRunRequest request, Plan plan, Target target) {
        Scenario base = plan.scenario();
        Scenario effective;
        try {
            // The target's settings are checked with the definition's cluster, the combination a backend would be asked to open
            // (two brokers from base port 65535 leave the port range): before any record or session exists.
            studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification cluster = base.cluster().withEndpoints(target.endpoints());
            if (target.security().isPresent()) {
                cluster = cluster.withSecurity(target.security().get());
            }
            effective = plan.definition().bindTarget(cluster);
        } catch (IllegalArgumentException | NullPointerException bad) {
            throw invalid("the execution target is not valid with the definition's cluster: " + bad.getMessage());
        }
        var policy = request.getEvidencePolicy();
        if (policy == RemoteProto.RunEvidencePolicy.UNRECOGNIZED) throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT, "unknown evidence policy");
        boolean retain = policy == RemoteProto.RunEvidencePolicy.RUN_EVIDENCE_POLICY_RETAIN_TERMINAL;
        var binding = ActorReports.binding(request);
        String baseFingerprint = Fingerprint.ofRunCreation(request.getDefinition(), request.getTarget(), retain);
        String bindingDigest = binding == null ? "" : Fingerprint.ofActorBinding(binding);
        return new Launch(plan, target, effective, binding == null ? baseFingerprint : baseFingerprint + ":" + bindingDigest,
                retain, binding, request.getDefinition().getWorkload().getActorPlan(), bindingDigest);
    }

    /**
     * Binds a plan to a target for a managed run. There is no external actor binding: the provider is the client, so the run
     * has no intervention receipt and no consumer completion. The request identity extends the creation identity with the
     * execution mode and the exact provider, leaving every existing fingerprint unchanged.
     */
    static Launch launchManaged(RemoteProto.CreateManagedRunRequest request, Plan plan, Target target,
            studio.goodlabs.kafka.kestrel.api.ActorExecutorProvider.Descriptor descriptor) {
        var asRun = RemoteProto.CreateRunRequest.newBuilder().setIdempotencyKey(request.getIdempotencyKey())
                .setDefinition(request.getDefinition()).setTarget(request.getTarget()).setEvidencePolicy(request.getEvidencePolicy()).build();
        var base = launchWithoutBinding(asRun, plan, target);
        String fingerprint = base.fingerprint() + ":managed:" + descriptor.reference().id().length() + ":" + descriptor.reference().id()
                + "@" + descriptor.reference().revision();
        return new Launch(plan, target, base.scenario(), fingerprint, base.retainEvidence(), null, request.getDefinition().getWorkload().getActorPlan(), "",
                Optional.of(descriptor));
    }

    /**
     * Binds a plan to a target for a run whose operations a remote consumer performs through a binding session. There is no external actor
     * binding and no provider: the consumer is the client and the host invokes it. The request identity extends the creation identity with the
     * lane and the digest of the declaration, so a replay on another lane, or with another declaration, is a conflict and never a second run.
     */
    static Launch launchBound(RemoteProto.CreateBoundRunRequest request, Plan plan, Target target, BindingDeclarations.Decoded declaration) {
        var asRun = RemoteProto.CreateRunRequest.newBuilder().setIdempotencyKey(request.getIdempotencyKey())
                .setDefinition(request.getDefinition()).setTarget(request.getTarget()).setEvidencePolicy(request.getEvidencePolicy()).build();
        var base = launchWithoutBinding(asRun, plan, target);
        return new Launch(plan, target, base.scenario(), base.fingerprint() + ":bound:" + declaration.digest(), base.retainEvidence(), null,
                request.getDefinition().getWorkload().getActorPlan(), declaration.digest(), Optional.empty(), Optional.of(declaration));
    }

    private static Launch launchWithoutBinding(RemoteProto.CreateRunRequest request, Plan plan, Target target) {
        Scenario effective;
        try {
            var cluster = plan.scenario().cluster().withEndpoints(target.endpoints());
            if (target.security().isPresent()) cluster = cluster.withSecurity(target.security().get());
            effective = plan.definition().bindTarget(cluster);
        } catch (IllegalArgumentException | NullPointerException bad) {
            throw invalid("the execution target is not valid with the definition's cluster: " + bad.getMessage());
        }
        var policy = request.getEvidencePolicy();
        if (policy == RemoteProto.RunEvidencePolicy.UNRECOGNIZED) throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT, "unknown evidence policy");
        boolean retain = policy == RemoteProto.RunEvidencePolicy.RUN_EVIDENCE_POLICY_RETAIN_TERMINAL;
        return new Launch(plan, target, effective, Fingerprint.ofRunCreation(request.getDefinition(), request.getTarget(), retain), retain, null,
                request.getDefinition().getWorkload().getActorPlan(), "");
    }

    /**
     * Decodes a definition completely, or refuses it. Nothing here calls a backend and nothing names one.
     *
     * @param holds whether this host serves the hold actions (a hold rule in an arm step is refused otherwise)
     */
    static Plan toPlan(RemoteProto.ScenarioDefinition definition, boolean holds) {
        if (definition.getSchemaVersion() == 0) {
            throw invalid("schema_version is required; this host knows version " + SCHEMA_VERSION);
        }
        if (definition.getSchemaVersion() != SCHEMA_VERSION) {
            throw RemoteErrors.unsupportedFeatures(List.of("scenario.schema.v" + Integer.toUnsignedString(definition.getSchemaVersion())));
        }
        if (definition.getName().isBlank()) {
            throw invalid("the scenario needs a name");
        }
        if (definition.getDeadlineMillis() == 0) {
            throw invalid("deadline_millis is required and must be positive");
        }
        if (definition.getAssertionsCount() == 0) {
            throw invalid("a scenario with no assertions proves nothing: state at least one");
        }
        ClusterSpecification cluster;
        try {
            if (!definition.hasCluster()) {
                throw new IllegalArgumentException("the cluster specification names no Kafka release");
            }
            if (definition.getCluster().hasSecurity()) {
                // A definition is retained, exported and echoed; a secret is write-only and must not be (ADR-0017, session security).
                // Security is where and how a run executes, not what it tests: it comes with the execution target (#205).
                throw invalid("a portable definition carries no security: it is retained, exported and echoed, and a key or a password "
                        + "is write-only. State it in the execution target of the run");
            }
            if (definition.getCluster().hasEndpoints()
                    && !definition.getCluster().getEndpoints().equals(RemoteProto.EndpointSpec.getDefaultInstance())) {
                throw invalid("a portable definition carries no endpoint settings: state them in the execution target of the run");
            }
            cluster = HostCore.specification(definition.getCluster());
        } catch (IllegalArgumentException | NullPointerException bad) {
            throw invalid("the cluster is not valid: " + bad.getMessage());
        }
        Optional<ActorWorkload> declaredActorWorkload = Optional.empty();
        List<Step> steps;
        List<Assertion> assertions = new ArrayList<>();
        List<ScenarioVariant> variants = new ArrayList<>();
        Map<String, String> bound = new TreeMap<>();
        ScenarioCompatibility compatibility;
        Set<studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement> stated = new java.util.LinkedHashSet<>();
        try {
            // Parameters, fragments and arguments are expanded here, once: the engine runs plain steps and has no variable.
            List<Fragment.Parameter> declared = parameters(definition.getParametersList());
            UnaryOperator<String> binding = Fragment.binding(declared, definition.getArgumentsMap());
            declared.forEach(parameter -> bound.put(parameter.name(), binding.apply("${" + parameter.name() + "}")));
            Decoder decoder = new Decoder(declaresWorkload(definition), holds, fragments(definition, holds), binding);
            if (definition.getVariantsCount() > 0 && definition.getStepsCount() > 0) {
                throw invalid("a definition with variants takes its steps from the selected variant: state no steps of its own");
            }
            steps = Steps.map(decoder.steps(definition.getStepsList(), "step", 0, true), binding);
            // One wire form per plan: every reference of an assertion is in the plan's own form (mixing them is refused, not read).
            var form = definition.getWorkload().hasActorPlan()
                    ? studio.goodlabs.kafka.kestrel.definition.internal.ActionRefs.formOf(definition.getWorkload().getActorPlan())
                    : studio.goodlabs.kafka.kestrel.definition.internal.ActionRefs.Form.LEGACY_ORDINAL;
            for (int i = 0; i < definition.getAssertionsCount(); i++) {
                studio.goodlabs.kafka.kestrel.definition.internal.ActionRefs.requireForm(definition.getAssertions(i), form);
                assertions.add(assertion(i + 1, definition.getAssertions(i), binding));
            }
            if (definition.getWorkload().hasActorPlan()) {
                if (definition.getVariantsCount()!=0 || definition.getFragmentsCount()!=0)
                    throw invalid("actor workload v1 requires a concrete external scenario without variants or fragments");
                var actorWorkload=ActorWorkloadCodec.decode(definition.getWorkload().getActorPlan());
                declaredActorWorkload = Optional.of(actorWorkload);
            }
            for (RemoteProto.VariantSpec variant : definition.getVariantsList()) {
                String where = "variant '" + variant.getName() + "'";
                List<Step> variantSteps = Steps.map(decoder.steps(variant.getStepsList(), where + " step", 0, true), binding);
                List<RuntimePremise> premises = new ArrayList<>();
                for (RemoteProto.PremiseSpec premise : variant.getPremisesList()) {
                    premises.add(premise(where, premise));
                }
                variants.add(new ScenarioVariant(variant.getName(), requirements(where, variant.getApplicabilityList()), variantSteps, premises));
            }
            if (definition.hasClient() && !declaresWorkload(definition)) {
                throw invalid("a client profile describes the external workload's client, and the run has no external workload");
            }
            ClientProfile client = definition.hasClient()
                    ? ClientProfile.declared(definition.getClient().getLibrary(),
                            definition.getClient().getModesList().stream().map(ClientProtocolMode::new).collect(java.util.stream.Collectors.toSet()))
                    : ClientProfile.undeclared();
            compatibility = new ScenarioCompatibility(requirements("the definition", definition.getRequirementsList()), client);
            for (String id : definition.getStatedCapabilityIdsList()) {
                stated.add(studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement.of(id));
            }
        } catch (IllegalArgumentException | NullPointerException bad) {
            throw invalid("the definition is not valid: " + bad.getMessage());
        }
        Scenario scenario;
        try {
            scenario = new Scenario(
                    definition.getName(), cluster, stated, steps, assertions,
                    Duration.ofMillis(Integer.toUnsignedLong(definition.getDeadlineMillis())), compatibility, variants);
        } catch (IllegalArgumentException | NullPointerException bad) {
            throw invalid("the scenario is not valid: " + bad.getMessage());
        }
        PortableScenario portable;
        try {
            var planForm = definition.getWorkload().hasActorPlan()
                    ? studio.goodlabs.kafka.kestrel.definition.internal.ActionRefs.formOf(definition.getWorkload().getActorPlan())
                    : studio.goodlabs.kafka.kestrel.definition.internal.ActionRefs.Form.LEGACY_ORDINAL;
            portable = new PortableScenario(scenario, declaredActorWorkload.<studio.goodlabs.kafka.kestrel.domain.scenario.WorkloadContract>map(studio.goodlabs.kafka.kestrel.domain.scenario.WorkloadContract.ActorPlan::new)
                    .orElseGet(() -> declaresWorkload(definition) ? new studio.goodlabs.kafka.kestrel.domain.scenario.WorkloadContract.Untyped() : new studio.goodlabs.kafka.kestrel.domain.scenario.WorkloadContract.None()),
                    slots(definition.getInsertionSlotsList(), planForm), lineage(definition));
        } catch (IllegalArgumentException | NullPointerException bad) {
            throw invalid("the definition is not valid: " + bad.getMessage());
        }
        var invalidDefinition = studio.goodlabs.kafka.kestrel.application.service.ScenarioValidation.validate(portable);
        if (invalidDefinition.isPresent()) {
            throw invalid(((ScenarioOutcome.Invalid) invalidDefinition.orElseThrow()).detail());
        }
        var inspection = studio.goodlabs.kafka.kestrel.application.service.ScenarioValidation.inspect(portable);
        List<RemoteProto.VariantCapabilities> variantCapabilities = new ArrayList<>();
        for (var variant : inspection.variants()) {
            variantCapabilities.add(RemoteProto.VariantCapabilities.newBuilder().setVariant(variant.name())
                    .addAllRequiredCapabilityIds(ids(variant.requirements())).build());
        }
        Set<String> union = new java.util.TreeSet<>(ids(inspection.union()));
        String digest = Fingerprint.ofDefinition(definition);
        var provenance = RemoteProto.DefinitionProvenance.newBuilder()
                .setDigest("sha-256:" + digest).setSchemaVersion(definition.getSchemaVersion()).setName(definition.getName())
                .setRevision(definition.getRevision()).putAllParameters(bound).addAllRequiredCapabilityIds(union);
        if (definition.hasLineage()) provenance.setDerivedFromDigest(definition.getLineage().getBaseDigest()).setLineageKind(definition.getLineage().getKind());
        var provenanceMessage = provenance.build();
        return new Plan(
                portable, digest, portable.externalBarriers(), provenanceMessage, variantCapabilities,
                assertions.stream().anyMatch(a -> a instanceof EvidenceAssertion evidence && evidence.requiresWorkload()));
    }

    /** The insertion slots a definition declares, each anchored in the plan's own wire form (a slot in the other form is refused). */
    static List<studio.goodlabs.kafka.kestrel.domain.scenario.InsertionSlot> slots(List<RemoteProto.InsertionSlot> wire,
            studio.goodlabs.kafka.kestrel.definition.internal.ActionRefs.Form form) {
        var slots = new ArrayList<studio.goodlabs.kafka.kestrel.domain.scenario.InsertionSlot>();
        for (var slot : wire) slots.add(slot(slot, form));
        return slots;
    }

    static studio.goodlabs.kafka.kestrel.domain.scenario.InsertionSlot slot(RemoteProto.InsertionSlot slot,
            studio.goodlabs.kafka.kestrel.definition.internal.ActionRefs.Form form) {
        var covers = new studio.goodlabs.kafka.kestrel.domain.scenario.Footprint(
                new java.util.TreeSet<>(slot.getCovers().getApiKeysList()), new java.util.TreeSet<>(slot.getCovers().getTopicsList()),
                new java.util.TreeSet<>(slot.getCovers().getPartitionsList()), slot.getCovers().getUsesExistingClient(),
                slot.getCovers().getOpensConnection(), slot.getCovers().getConsumesTime());
        switch (slot.getAnchorCase()) {
            case ACTION:
                var anchor = slot.getAction();
                return new studio.goodlabs.kafka.kestrel.domain.scenario.InsertionSlot(
                        new studio.goodlabs.kafka.kestrel.domain.scenario.InsertionSlot.ActionAnchor(
                                studio.goodlabs.kafka.kestrel.definition.internal.ActionRefs.decode(anchor.getAction(), form), position(anchor.getPosition())),
                        covers, slot.getFixture());
            case CHECKPOINT:
                return studio.goodlabs.kafka.kestrel.domain.scenario.InsertionSlot.atCheckpoint(
                        studio.goodlabs.kafka.kestrel.domain.identity.CheckpointRef.of(slot.getCheckpoint()), covers, slot.getFixture());
            default:
                throw new IllegalArgumentException("an insertion slot states no anchor");
        }
    }

    static studio.goodlabs.kafka.kestrel.domain.scenario.ScenarioExtension.Position position(RemoteProto.InsertionPosition wire) {
        switch (wire) {
            case INSERTION_POSITION_BEFORE: return studio.goodlabs.kafka.kestrel.domain.scenario.ScenarioExtension.Position.BEFORE;
            case INSERTION_POSITION_AFTER: return studio.goodlabs.kafka.kestrel.domain.scenario.ScenarioExtension.Position.AFTER;
            default: throw new IllegalArgumentException("an insertion states no position");
        }
    }

    static Optional<studio.goodlabs.kafka.kestrel.domain.scenario.Lineage> lineage(RemoteProto.ScenarioDefinition definition) {
        if (!definition.hasLineage()) return Optional.empty();
        var wire = definition.getLineage();
        switch (wire.getKind()) {
            case LINEAGE_KIND_EXTENSION: return Optional.of(studio.goodlabs.kafka.kestrel.domain.scenario.Lineage.extending(wire.getBaseDigest()));
            case LINEAGE_KIND_DERIVATION: return Optional.of(studio.goodlabs.kafka.kestrel.domain.scenario.Lineage.derivedFrom(wire.getBaseDigest()));
            default: throw new IllegalArgumentException("a lineage states neither an extension nor a derivation");
        }
    }

    /**
     * Decodes a wire extension with the same step and assertion decoders as a definition. An extension has no variable scope of
     * its own (no parameters, fragments or arguments), so its text is taken as written.
     */
    static studio.goodlabs.kafka.kestrel.domain.scenario.ScenarioExtension toExtension(RemoteProto.ScenarioExtension wire, boolean holds) {
        try {
            UnaryOperator<String> asWritten = text -> text;
            Decoder decoder = new Decoder(true, holds, Map.of(), asWritten);
            var checkpoints = new ArrayList<studio.goodlabs.kafka.kestrel.domain.scenario.ScenarioExtension.Checkpoint>();
            for (var checkpoint : wire.getCheckpointsList()) {
                checkpoints.add(new studio.goodlabs.kafka.kestrel.domain.scenario.ScenarioExtension.Checkpoint(studio.goodlabs.kafka.kestrel.domain.identity.CheckpointRef.of(checkpoint.getCheckpoint()),
                        decoder.steps(checkpoint.getBeforeResumeList(), "extension step", 0, false), checkpoint.getDeclareIntervention()));
            }
            var assertions = new ArrayList<Assertion>();
            for (int i = 0; i < wire.getAssertionsCount(); i++) assertions.add(assertion(i + 1, wire.getAssertions(i), asWritten));
            return new studio.goodlabs.kafka.kestrel.domain.scenario.ScenarioExtension(wire.getName(), checkpoints, insertions(wire.getActionsList()), assertions);
        } catch (IllegalArgumentException | NullPointerException bad) {
            throw invalid("the extension is not valid: " + bad.getMessage());
        }
    }

    /**
     * Inserted actions are always in the id form (each has a name), whatever form the base plan is in, so the plan an insertion
     * builds can be encoded canonically. The anchor is a reference in either form: it names an id of the base plan.
     */
    static List<studio.goodlabs.kafka.kestrel.domain.scenario.ScenarioExtension.ActionInsertion> insertions(List<RemoteProto.ActionInsertion> wire) {
        var all = new ArrayList<studio.goodlabs.kafka.kestrel.domain.scenario.ScenarioExtension.ActionInsertion>();
        for (var insertion : wire) {
            var planned = new ArrayList<studio.goodlabs.kafka.kestrel.domain.scenario.PlannedAction>();
            for (var action : insertion.getActionsList()) {
                if (action.getId().isEmpty()) throw new IllegalArgumentException("an inserted action has an id: it is named, never positional");
                planned.add(new studio.goodlabs.kafka.kestrel.domain.scenario.PlannedAction(
                        studio.goodlabs.kafka.kestrel.domain.identity.ActionId.parse(action.getId()),
                        ActorWorkloadCodec.action(action, studio.goodlabs.kafka.kestrel.definition.internal.ActionRefs.Form.ID)));
            }
            all.add(new studio.goodlabs.kafka.kestrel.domain.scenario.ScenarioExtension.ActionInsertion(
                    new studio.goodlabs.kafka.kestrel.domain.identity.ActionRef(studio.goodlabs.kafka.kestrel.definition.internal.ActionRefs.idOf(insertion.getAnchor())),
                    position(insertion.getPosition()), planned));
        }
        return all;
    }

    /** Decodes a wire derivation of {@code base}: the same step, action and assertion decoders as a definition. */
    static studio.goodlabs.kafka.kestrel.domain.scenario.Derivation toDerivation(PortableScenario base,
            Optional<studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue.Entry> origin, RemoteProto.DeriveScenario wire, boolean holds) {
        try {
            UnaryOperator<String> asWritten = text -> text;
            Decoder decoder = new Decoder(true, holds, Map.of(), asWritten);
            var checkpoints = new ArrayList<studio.goodlabs.kafka.kestrel.domain.scenario.ScenarioExtension.Checkpoint>();
            for (var checkpoint : wire.getCheckpointsList()) {
                checkpoints.add(new studio.goodlabs.kafka.kestrel.domain.scenario.ScenarioExtension.Checkpoint(
                        studio.goodlabs.kafka.kestrel.domain.identity.CheckpointRef.of(checkpoint.getCheckpoint()),
                        decoder.steps(checkpoint.getBeforeResumeList(), "derivation step", 0, false), checkpoint.getDeclareIntervention()));
            }
            var assertions = new ArrayList<Assertion>();
            for (int i = 0; i < wire.getAssertionsCount(); i++) assertions.add(assertion(i + 1, wire.getAssertions(i), asWritten));
            var slots = new ArrayList<studio.goodlabs.kafka.kestrel.domain.scenario.InsertionSlot>();
            for (var slot : wire.getInsertionSlotsList()) slots.add(slot(slot, studio.goodlabs.kafka.kestrel.definition.internal.ActionRefs.Form.ID));
            return new studio.goodlabs.kafka.kestrel.domain.scenario.Derivation(base, origin, wire.getName(), checkpoints, insertions(wire.getActionsList()),
                    assertions, new java.util.TreeSet<>(wire.getRestatedAssertionsList()), wire.getRestateAllAssertions(), slots);
        } catch (IllegalArgumentException | NullPointerException bad) {
            throw invalid("the derivation is not valid: " + bad.getMessage());
        }
    }

    private static List<String> ids(Set<studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement> requirements) {
        return requirements.stream().map(requirement -> requirement.id().value()).sorted().toList();
    }



    private static CompatibilityRequirements requirements(String where, List<RemoteProto.CompatibilityRequirementSpec> wire) {
        List<CompatibilityRequirement> all = new ArrayList<>();
        for (RemoteProto.CompatibilityRequirementSpec spec : wire) {
            switch (spec.getKindCase()) {
                case API_VERSIONS: {
                    RemoteProto.ApiVersionsRequirement api = spec.getApiVersions();
                    all.add(new CompatibilityRequirement.ApiVersions(apiKey(where, api.hasApiKey(), api.getApiKey()),
                            versionRange(where, api.hasMin(), api.getMin(), api.hasMax(), api.getMax())));
                    break;
                }
                case FEATURE: {
                    RemoteProto.FeatureRequirement feature = spec.getFeature();
                    if (feature.getFeature().isBlank()) {
                        throw invalid(where + ": a feature requirement must name the feature");
                    }
                    FeatureId id = new FeatureId(feature.getFeature());
                    switch (feature.getState()) {
                        case FEATURE_REQUIREMENT_STATE_ENABLED:
                            all.add(feature.hasMinLevel()
                                    ? CompatibilityRequirement.Feature.enabledAtLevel(id, feature.getMinLevel())
                                    : CompatibilityRequirement.Feature.enabled(id));
                            break;
                        case FEATURE_REQUIREMENT_STATE_DISABLED:
                            if (feature.hasMinLevel()) {
                                throw invalid(where + ": a feature level only applies to an enabled feature");
                            }
                            all.add(CompatibilityRequirement.Feature.disabled(id));
                            break;
                        case FEATURE_REQUIREMENT_STATE_ABSENT:
                            if (feature.hasMinLevel()) {
                                throw invalid(where + ": a feature level only applies to an enabled feature");
                            }
                            all.add(CompatibilityRequirement.Feature.absent(id));
                            break;
                        default:
                            throw invalid(where + ": the requirement on feature " + feature.getFeature() + " states no state");
                    }
                    break;
                }
                case CLIENT_MODE:
                    all.add(new CompatibilityRequirement.ClientMode(new ClientProtocolMode(spec.getClientMode().getMode())));
                    break;
                default:
                    throw invalid(where + ": a requirement states no kind");
            }
        }
        return new CompatibilityRequirements(all);
    }

    private static RuntimePremise premise(String where, RemoteProto.PremiseSpec spec) {
        if (spec.getKindCase() != RemoteProto.PremiseSpec.KindCase.API_VERSION_OBSERVED) {
            throw invalid(where + ": a premise states no kind");
        }
        RemoteProto.ApiVersionObservedPremise observed = spec.getApiVersionObserved();
        return new RuntimePremise.ApiVersionObserved(apiKey(where, observed.hasApiKey(), observed.getApiKey()),
                versionRange(where, observed.hasMin(), observed.getMin(), observed.hasMax(), observed.getMax()));
    }

    private static KafkaApiKey apiKey(String where, boolean set, int value) {
        if (!set) {
            throw invalid(where + ": an API must state its key (0 is Produce, so not set is not 0)");
        }
        return KafkaApiKey.of(value);
    }

    private static ApiVersionRange versionRange(String where, boolean hasMin, int min, boolean hasMax, int max) {
        if (!hasMin || !hasMax) {
            throw invalid(where + ": a version range must state both bounds");
        }
        if (min < 0 || max < 0 || max > Short.MAX_VALUE) {
            throw invalid(where + ": a version bound is out of range");
        }
        return ApiVersionRange.of(min, max);
    }

    private static List<Fragment.Parameter> parameters(List<RemoteProto.ParameterDecl> wire) {
        List<Fragment.Parameter> parameters = new ArrayList<>();
        for (RemoteProto.ParameterDecl decl : wire) {
            Optional<String> value = decl.hasDefaultValue() ? Optional.of(decl.getDefaultValue()) : Optional.empty();
            switch (decl.getType()) {
                case PARAMETER_TYPE_STRING:
                    if (!decl.hasPattern()) {
                        throw invalid("string parameter " + decl.getName() + " must state its pattern");
                    }
                    parameters.add(Fragment.Parameter.string(decl.getName(), decl.getPattern(), value));
                    break;
                case PARAMETER_TYPE_INTEGER:
                    if (!decl.hasMin() || !decl.hasMax()) {
                        throw invalid("integer parameter " + decl.getName() + " must state its range (min and max)");
                    }
                    parameters.add(new Fragment.Parameter(decl.getName(), Fragment.Type.INTEGER, Optional.empty(),
                            OptionalLong.of(decl.getMin()), OptionalLong.of(decl.getMax()), value));
                    break;
                default:
                    throw invalid("parameter " + decl.getName() + " states no type");
            }
        }
        return parameters;
    }

    /** True when the definition declares a workload, typed or not. An unset union is refused: it must never read as "no workload". */
    static boolean declaresWorkload(RemoteProto.ScenarioDefinition definition) {
        return switch (definition.getWorkload().getKindCase()) {
            case NONE -> false;
            case UNTYPED, ACTOR_PLAN -> true;
            case KIND_NOT_SET -> throw invalid("the definition states no workload: use none, untyped or an actor plan");
        };
    }

    private static Map<String, Fragment> fragments(RemoteProto.ScenarioDefinition definition, boolean holds) {
        Map<String, Fragment> fragments = new java.util.LinkedHashMap<>();
        // A fragment's own steps may not invoke one (no recursion) and are decoded as written: ${...} stays text until an invocation.
        Decoder inside = new Decoder(declaresWorkload(definition), holds, Map.of(), text -> text);
        for (RemoteProto.FragmentDecl decl : definition.getFragmentsList()) {
            if (fragments.containsKey(decl.getName())) {
                throw invalid("fragment " + decl.getName() + " is declared twice");
            }
            fragments.put(decl.getName(), new Fragment(decl.getName(), parameters(decl.getParametersList()),
                    inside.steps(decl.getStepsList(), "fragment " + decl.getName() + " step", 0, false)));
        }
        return fragments;
    }

    /** Decodes the steps of a definition: nothing is defaulted, an unset or unknown thing is refused. */
    private static final class Decoder {
        private final boolean externalWorkload;
        private final boolean holds;
        private final Map<String, Fragment> fragments;
        private final UnaryOperator<String> binding;

        Decoder(boolean externalWorkload, boolean holds, Map<String, Fragment> fragments, UnaryOperator<String> binding) {
            this.externalWorkload = externalWorkload;
            this.holds = holds;
            this.fragments = fragments;
            this.binding = binding;
        }

        List<Step> steps(List<RemoteProto.ScenarioStep> wire, String where, int depth, boolean allowInvoke) {
            if (depth > Steps.MAX_DEPTH) {
                throw invalid(where + " is nested deeper than " + Steps.MAX_DEPTH);
            }
            List<Step> steps = new ArrayList<>();
            for (int i = 0; i < wire.size(); i++) {
                steps.addAll(step(where + " " + (i + 1), wire.get(i), depth, allowInvoke));
            }
            return steps;
        }

        private List<Step> step(String label, RemoteProto.ScenarioStep wire, int depth, boolean allowInvoke) {
            switch (wire.getKindCase()) {
                case START_WORKLOAD:
                    return List.of(new Step.StartWorkload());
                case AWAIT_WORKLOAD:
                    return List.of(new Step.AwaitWorkload());
                case AWAIT_WORKLOAD_CHECKPOINT:
                    return List.of(new Step.AwaitWorkloadCheckpoint(wire.getAwaitWorkloadCheckpoint().getName(), wire.getAwaitWorkloadCheckpoint().getLiveControlLane() ? Step.CheckpointMode.LIVE_CONTROL_LANE : Step.CheckpointMode.QUIESCENT));
                case RESUME_WORKLOAD:
                    return List.of(new Step.ResumeWorkload(wire.getResumeWorkload().getName()));
                case PREPARE_OBSERVATION:
                    if (!wire.getPrepareObservation().hasSelector()) {
                        throw invalid(label + " must state its selector");
                    }
                    return List.of(new Step.PrepareObservation(new RuleId(wire.getPrepareObservation().getRuleId()),
                            RemoteFaults.selectorToDomain(wire.getPrepareObservation().getSelector())));
                case AWAIT_OBSERVATION:
                    if (!externalWorkload) {
                        throw invalid(label + " waits for traffic and the run has no external workload to produce it");
                    }
                    return List.of(new Step.AwaitObservation(new RuleId(wire.getAwaitObservation().getRuleId()),wire.getAwaitObservation().hasTimeoutMillis()?Optional.of(Duration.ofMillis(wire.getAwaitObservation().getTimeoutMillis())):Optional.empty()));
                case ARM:
                    if (!wire.getArm().hasRule()) {
                        throw invalid(label + " must state its rule");
                    }
                    return List.of(new Step.Inject(RemoteFaults.toDomain(wire.getArm().getRule(), holds)));
                case PLACE_GROUP_AWAY_FROM_SHARE: return List.of(new Step.PlaceGroupAwayFromShare(StateQueryCodec.shareKey(wire.getPlaceGroupAwayFromShare())));
                case PLACE_TRANSACTION_COORDINATOR:
                    var transactionPlace=wire.getPlaceTransactionCoordinator();if(!transactionPlace.hasBroker())throw invalid(label+" must state a placement broker");return List.of(new Step.PlaceTransactionCoordinator(transactionPlace.getTransactionalId(),transactionPlace.getBroker()));
                case PLACE_GROUP_COORDINATOR:
                    var place=wire.getPlaceGroupCoordinator();if(!place.hasBroker())throw invalid(label+" must state a placement broker");return List.of(new Step.PlaceGroupCoordinator(place.getGroup(),place.getBroker()));
                case AWAIT_PARTITION_PROGRESS: {var e=wire.getAwaitPartitionProgress();return List.of(new Step.AwaitPartitionProgress(e.getName(),e.getPriorWitness(),partitionOf(e.hasPartition(),e.getPartition(),text->text),e.getExpectedEnd(),e.hasApi()?java.util.OptionalInt.of(e.getApi()):java.util.OptionalInt.empty(),e.hasBroker()?java.util.OptionalInt.of(e.getBroker()):java.util.OptionalInt.empty(),Duration.ofMillis(e.getTimeoutMillis())));}
                case AWAIT_CONNECTION_REJECTION: {var e=wire.getAwaitConnectionRejection();if(!e.hasBroker())throw invalid(label+" must name a broker");return List.of(new Step.AwaitConnectionRejection(e.getName(),e.getPriorWitness(),e.getBroker(),e.getMinimum(),Duration.ofMillis(e.getTimeoutMillis())));}
                case AWAIT_GROUP_EMPTY: {var e=wire.getAwaitGroupEmpty();return List.of(new Step.AwaitGroupEmpty(e.getName(),e.getPriorWitness(),e.getGroup(),Duration.ofMillis(e.getTimeoutMillis())));}
                case AWAIT_TRANSACTION_EXPIRY:
                    var expiry=wire.getAwaitTransactionExpiry();
                    return List.of(new Step.AwaitTransactionExpiry(expiry.getName(),expiry.getPriorWitness(),expiry.getTransactionalId(),expiry.getExpectedTimeoutMillis(),Duration.ofMillis(expiry.getTimeoutMillis())));
                case AWAIT_INCREMENTAL_FETCH:
                    if(!externalWorkload || !wire.getAwaitIncrementalFetch().hasBroker()) throw invalid(label + " needs an external workload and broker");
                    return List.of(new Step.AwaitIncrementalFetch(wire.getAwaitIncrementalFetch().getBroker(),Duration.ofMillis(wire.getAwaitIncrementalFetch().getTimeoutMillis()),wire.getAwaitIncrementalFetch().hasMinimumConnections()?wire.getAwaitIncrementalFetch().getMinimumConnections():1,wire.getAwaitIncrementalFetch().getMinimumForgotten(),wire.getAwaitIncrementalFetch().hasAfterWitness()?Optional.of(wire.getAwaitIncrementalFetch().getAfterWitness()):Optional.empty()));
                case AWAIT_FAULT_MATCHED: return List.of(new Step.AwaitFaultMatched(new RuleId(wire.getAwaitFaultMatched().getRuleId()),Duration.ofMillis(wire.getAwaitFaultMatched().getTimeoutMillis())));
                case AWAIT_FAULT_APPLIED:
                    return List.of(new Step.AwaitFaultApplied(new RuleId(wire.getAwaitFaultApplied().getRuleId()), java.time.Duration.ofMillis(wire.getAwaitFaultApplied().getTimeoutMillis())));
                case AWAIT_HOLD:
                    if (wire.getAwaitHold().getRuleId().isBlank()) throw invalid(label + " must name the armed hold");
                    return List.of(new Step.AwaitHold(new RuleId(wire.getAwaitHold().getRuleId()),wire.getAwaitHold().hasResponseWithheldTimeoutMillis()?Optional.of(Duration.ofMillis(wire.getAwaitHold().getResponseWithheldTimeoutMillis())):Optional.empty()));
                case DISARM_FAULT:
                    return List.of(new Step.DisarmFault(new RuleId(wire.getDisarmFault().getRuleId())));
                case RELEASE_HOLD:
                    if (wire.getReleaseHold().getRuleId().isBlank()) {
                        throw invalid(label + " must name the rule whose hold it releases");
                    }
                    return List.of(new Step.ReleaseHold(new RuleId(wire.getReleaseHold().getRuleId()),wire.getReleaseHold().hasSeverCoordinatorWitness()?Optional.of(wire.getReleaseHold().getSeverCoordinatorWitness()):Optional.empty(),wire.getReleaseHold().hasPeerCloseTimeoutMillis()?Optional.of(Duration.ofMillis(Integer.toUnsignedLong(wire.getReleaseHold().getPeerCloseTimeoutMillis()))):Optional.empty()));
                case PARALLEL: {
                    RemoteProto.ParallelStep parallel = wire.getParallel();
                    Step.JoinPolicy policy;
                    switch (parallel.getJoin()) {
                        case JOIN_POLICY_WAIT_ALL:
                            policy = Step.JoinPolicy.WAIT_ALL;
                            break;
                        default:
                            throw invalid(label + " must state WAIT_ALL as its join policy");
                    }
                    List<Step.Branch> branches = new ArrayList<>();
                    for (RemoteProto.BranchSpec branch : parallel.getBranchesList()) {
                        branches.add(new Step.Branch(branch.getName(),
                                steps(branch.getStepsList(), label + " branch " + branch.getName() + " step", depth + 1, allowInvoke)));
                    }
                    return List.of(new Step.Parallel(parallel.getName(), branches, policy));
                }
                case CONDITIONAL: {
                    RemoteProto.ConditionalStep conditional = wire.getConditional();
                    return List.of(new Step.Conditional(conditional.getName(), condition(label, conditional.getCondition()),
                            steps(conditional.getThenList(), label + " then step", depth + 1, allowInvoke),
                            steps(conditional.getOtherwiseList(), label + " otherwise step", depth + 1, allowInvoke)));
                }
                case REPEAT: {
                    RemoteProto.RepeatStep repeat = wire.getRepeat();
                    if (Integer.toUnsignedLong(repeat.getMaxIterations()) > Step.Repeat.MAX_ITERATIONS) {
                        throw invalid(label + " repeats more than " + Step.Repeat.MAX_ITERATIONS + " times");
                    }
                    return List.of(new Step.Repeat(repeat.getName(), repeat.getMaxIterations(),
                            steps(repeat.getBodyList(), label + " body step", depth + 1, allowInvoke),
                            repeat.hasUntil() ? Optional.of(condition(label, repeat.getUntil())) : Optional.empty()));
                }
                case BARRIER:
                    return List.of(new Step.Barrier(wire.getBarrier().getName()));
                case AWAIT_SIGNAL:
                    if (!externalWorkload) {
                        throw invalid(label + " waits for an external signal and the run has no external workload to give it");
                    }
                    return List.of(new Step.AwaitSignal(wire.getAwaitSignal().getName()));
                case INVOKE: {
                    if (!allowInvoke) {
                        throw invalid(label + " invokes a fragment inside a fragment: fragments do not nest");
                    }
                    RemoteProto.InvokeFragmentStep invoke = wire.getInvoke();
                    Fragment fragment = fragments.get(invoke.getFragment());
                    if (fragment == null) {
                        throw invalid(label + " invokes fragment '" + invoke.getFragment() + "', which the definition does not declare");
                    }
                    Map<String, String> arguments = new TreeMap<>();
                    invoke.getArgumentsMap().forEach((name, value) -> arguments.put(name, binding.apply(value)));
                    try {
                        return fragment.expand(arguments);
                    } catch (IllegalArgumentException bad) {
                        throw invalid(label + " invokes fragment " + fragment.name() + ": " + bad.getMessage());
                    }
                }
                case WITNESS: {
                    RemoteProto.WitnessStep witness = wire.getWitness();
                    StateRequest request;
                    if (witness.hasQuery()) {
                        if (witness.getPartitionsCount() > 0) {
                            throw invalid(label + " states partitions and a query: state one of them");
                        }
                        // A query states the weakest guarantee the scenario accepts; unspecified is never read as the weakest.
                        request = new StateRequest(RemoteWitnesses.query(witness.getQuery()), RemoteWitnesses.minimum(witness.getMinimum()));
                    } else {
                        if (witness.getPartitionsCount() == 0) {
                            throw invalid(label + " must name at least one partition");
                        }
                        java.util.Set<TopicPartition> partitions = new java.util.HashSet<>();
                        witness.getPartitionsList().forEach(ref -> partitions.add(new TopicPartition(ref.getTopic(), ref.getPartition())));
                        request = StateRequest.unordered(new StateQuery.PartitionOffsets(partitions));
                    }
                    Step.WitnessTiming timing;
                    switch (witness.getTiming()) {
                        case WITNESS_TIMING_WHEN_REACHED:
                            timing = Step.WitnessTiming.WHEN_REACHED;
                            break;
                        case WITNESS_TIMING_AFTER_WORKLOAD:
                            timing = Step.WitnessTiming.AFTER_WORKLOAD;
                            break;
                        default:
                            throw invalid(label + " states no timing");
                    }
                    return List.of(new Step.Witness(witness.getName(), request, timing));
                }
                case MUTATE:
                    return List.of(new Step.Mutate(mutation(label, wire.getMutate())));
                case MUTATE_DURING_WORKLOAD:
                    return List.of(new Step.Mutate(mutation(label, wire.getMutateDuringWorkload()), Step.MutationTiming.DURING_WORKLOAD));
                default:
                    throw invalid(label + " states no step kind");
            }
        }

        private static Condition condition(String label, RemoteProto.ScenarioCondition wire) {
            switch (wire.getKindCase()) {
                case WITNESS_ANSWERED:
                    return new Condition.WitnessAnswered(wire.getWitnessAnswered().getWitness());
                case PARTITION_END_AT_LEAST:
                    RemoteProto.PartitionEndAtLeastCondition at = wire.getPartitionEndAtLeast();
                    if (!at.hasPartition()) {
                        throw invalid(label + " must state the partition of its condition");
                    }
                    if (!at.hasOffset()) {
                        throw invalid(label + " must state the offset of its condition (0 is a real claim, so not set is not 0)");
                    }
                    if (at.getOffset() < 0) {
                        throw invalid(label + " states an offset too large to compare");
                    }
                    return new Condition.PartitionEndAtLeast(at.getWitness(),
                            new TopicPartition(at.getPartition().getTopic(), at.getPartition().getPartition()), at.getOffset());
                default:
                    throw invalid(label + " states no condition");
            }
        }
    }

    /** A reference of an assertion; the form of every reference of the definition was checked against the plan's before the assertion is read. */
    private static studio.goodlabs.kafka.kestrel.domain.identity.ActionRef ref(RemoteProto.ActionRef wire) {
        return new studio.goodlabs.kafka.kestrel.domain.identity.ActionRef(studio.goodlabs.kafka.kestrel.definition.internal.ActionRefs.idOf(wire));
    }

    private static Assertion assertion(int number, RemoteProto.ScenarioAssertion wire, UnaryOperator<String> binding) {
        try {
            switch (wire.getKindCase()) {
                case FAULT_APPLIED:
                    RemoteProto.FaultAppliedAssertion applied = wire.getFaultApplied();
                    if (applied.getRuleId().isBlank()) {
                        throw new IllegalArgumentException("it must name the rule");
                    }
                    if (!applied.hasExactly()) {
                        throw new IllegalArgumentException("exactly must be stated (0 is a real claim, so not set is not 0)");
                    }
                    return new FaultAppliedAssertion(new RuleId(binding.apply(applied.getRuleId())), applied.getExactly());
                case FAULT_APPLICATION_WINDOW: {
                    var a=wire.getFaultApplicationWindow();
                    if(!a.hasApiKey() || !a.hasExactly())throw new IllegalArgumentException("fault window API and count must be explicit");
                    return new FaultApplicationWindowOracle(new RuleId(binding.apply(a.getRuleId())),KafkaApiKey.of(a.getApiKey()),a.getExactly(),binding.apply(a.getAfterWitness()),binding.apply(a.getThroughWitness()));
                }
                case REQUEST_OBSERVED:
                    RemoteProto.RequestObservedAssertion observed = wire.getRequestObserved();
                    if (!observed.hasAtLeast()) {
                        throw new IllegalArgumentException("at_least must be stated");
                    }
                    return new RequestObservedAssertion(
                            observed.hasApiKey() ? Optional.of(KafkaApiKey.of(observed.getApiKey())) : Optional.empty(), observed.getAtLeast());
                case COUNT: {
                    RemoteProto.CountAssertion count = wire.getCount();
                    CountOracle.Target target;
                    switch (count.getTarget()) {
                        case COUNT_TARGET_REQUESTS:
                            target = CountOracle.Target.REQUESTS;
                            break;
                        case COUNT_TARGET_RESPONSES:
                            target = CountOracle.Target.RESPONSES;
                            break;
                        default:
                            throw new IllegalArgumentException("a count states what it counts (requests or responses)");
                    }
                    if (!count.hasExpected()) {
                        throw new IllegalArgumentException("expected must be stated (0 is a real claim, so not set is not 0)");
                    }
                    return new CountOracle(requiredApi(count.hasApiKey(), count.getApiKey()), target,
                            comparison(count.getComparison().name(), count.getComparison() == RemoteProto.CountComparison.COUNT_COMPARISON_AT_LEAST,
                                    count.getComparison() == RemoteProto.CountComparison.COUNT_COMPARISON_AT_MOST,
                                    count.getComparison() == RemoteProto.CountComparison.COUNT_COMPARISON_EXACTLY),
                            count.getExpected(),binding.apply(count.getAfterWitness()),binding.apply(count.getThroughWitness()),binding.apply(count.getNamedTopic()));
                }
                case NEVER_OBSERVED: {
                    RemoteProto.NeverObservedAssertion never = wire.getNeverObserved();
                    return new NeverObservedOracle(requiredApi(never.hasApiKey(), never.getApiKey()),
                            never.hasErrorCode() ? Optional.of(KafkaErrorCode.of(never.getErrorCode())) : Optional.empty());
                }
                case OBSERVED_ORDER: {
                    List<KafkaApiKey> order = new ArrayList<>();
                    wire.getObservedOrder().getApiKeysList().forEach(api -> order.add(KafkaApiKey.of(api)));
                    return new ObservedOrderOracle(order);
                }
                case RECOVERY: {
                    RemoteProto.RecoveryAssertion recovery = wire.getRecovery();
                    if (recovery.getRuleId().isBlank()) {
                        throw new IllegalArgumentException("it must name the rule");
                    }
                    if (!recovery.hasWithinMillis()) {
                        throw new IllegalArgumentException("within_millis must be stated");
                    }
                    return new RecoveryOracle(new RuleId(binding.apply(recovery.getRuleId())),
                            requiredApi(recovery.hasApiKey(), recovery.getApiKey()),
                            Duration.ofMillis(Integer.toUnsignedLong(recovery.getWithinMillis())));
                }
                case STATE_INVARIANT: {
                    RemoteProto.StateInvariantAssertion state = wire.getStateInvariant();
                    List<StateInvariant> invariants = new ArrayList<>();
                    for (RemoteProto.StateInvariantSpec spec : state.getInvariantsList()) {
                        invariants.add(invariant(spec, binding));
                    }
                    return new StateInvariantOracle(binding.apply(state.getName()), invariants);
                }
                case TOPOLOGY_RECOVERY: {
                    var recovery = wire.getTopologyRecovery();
                    return new studio.goodlabs.kafka.kestrel.domain.assertion.TopologyRecoveryOracle(
                            partitionOf(recovery.hasPartition(), recovery.getPartition(), binding),
                            recovery.hasGroup() ? Optional.of(binding.apply(recovery.getGroup())) : Optional.empty(),
                            binding.apply(recovery.getBeforeWitness()), binding.apply(recovery.getAfterWitness()),
                            binding.apply(recovery.getTerminalWitness()));
                }
                case OFFSET_COMMIT_RETRY: {
                    var retry = wire.getOffsetCommitRetry();
                    return new studio.goodlabs.kafka.kestrel.domain.assertion.OffsetCommitRetryOracle(new RuleId(binding.apply(retry.getRuleId())),
                            binding.apply(retry.getGroup()), partitionOf(retry.hasPartition(), retry.getPartition(), binding),
                            binding.apply(retry.getIntermediateWitness()), binding.apply(retry.getAfterWitness()));
                }
                case RETRY_IDENTITY: {
                    var retry = wire.getRetryIdentity();
                    return new RetryIdentityOracle(new RuleId(binding.apply(retry.getRuleId())),
                            partitionOf(retry.hasPartition(), retry.getPartition(), binding), binding.apply(retry.getAfterWitness()),
                            retry.hasAppliedErrorCode() ? java.util.OptionalInt.of(retry.getAppliedErrorCode()) : java.util.OptionalInt.empty(),
                            retry.getBeforeApply(), retry.getNonIdempotent());
                }
                case EXACT_LOG: {
                    var exact = wire.getExactLog();
                    if (!exact.hasExpectedStart() || !exact.hasExpectedEnd()) {
                        throw new IllegalArgumentException("exact log requires both boundaries");
                    }
                    var records = exact.getRecordsList().stream().map(record ->
                            new studio.goodlabs.kafka.kestrel.domain.state.StateValue.LogRecord(record.getOffset(),
                                    record.hasKey() ? record.getKey().toByteArray() : null,
                                    record.hasValue() ? record.getValue().toByteArray() : null)).toList();
                    return new studio.goodlabs.kafka.kestrel.domain.assertion.ExactLogOracle(studio.goodlabs.kafka.kestrel.domain.identity.WitnessRef.log(binding.apply(exact.getWitness())),
                            partitionOf(exact.hasPartition(), exact.getPartition(), binding), exact.getExpectedStart(),
                            exact.getExpectedEnd(), records);
                }
                case READBACK: {
                    var phases = new ArrayList<studio.goodlabs.kafka.kestrel.domain.assertion.ReadbackOracle.Expected>();
                    for (var phase : wire.getReadback().getPhasesList()) {
                        var records = phase.getRecordsList().stream().map(r ->
                                new studio.goodlabs.kafka.kestrel.domain.assertion.ReadbackOracle.ExpectedRecord(r.getPartition(), r.getOffset(),
                                        r.hasKey() ? r.getKey() : null, r.getValue())).toList();
                        phases.add(new studio.goodlabs.kafka.kestrel.domain.assertion.ReadbackOracle.Expected(phase.getPhase(), readIsolation(phase.getIsolation()), records));
                    }
                    return new studio.goodlabs.kafka.kestrel.domain.assertion.ReadbackOracle(phases);
                }
                case ACTOR_READ:
                    return ActorReadReports.oracle(wire.getActorRead());
                case ACTOR_WIRE:
                    return ActorWireReports.oracle(wire.getActorWire());
                case NO_LOSS:
                    return new NoLossOracle(names(wire.getNoLoss().getLogWitnessesList(), binding));
                case NO_UNJUSTIFIED_DUPLICATES:
                    return new NoUnjustifiedDuplicatesOracle(names(wire.getNoUnjustifiedDuplicates().getLogWitnessesList(), binding));
                case FAULT_EFFECTIVENESS:
                    return new FaultEffectivenessOracle(names(wire.getFaultEffectiveness().getRulesList(), binding));
                case GROUP_CHURN: {
                    var c=wire.getGroupChurn();
                    return new GroupChurnOracle(binding.apply(c.getGroup()),binding.apply(c.getTopic()),c.getPartitions(),
                            binding.apply(c.getRoutingStart()),binding.apply(c.getBefore()),binding.apply(c.getAfter()),binding.apply(c.getTopologyAfter()),c.getRequireRejoin());
                }
                case REQUEST_API_ALLOWLIST: {
                    var a=wire.getRequestApiAllowlist();return new studio.goodlabs.kafka.kestrel.domain.assertion.RequestApiAllowlistOracle(binding.apply(a.getAfterWitness()),binding.apply(a.getThroughWitness()),a.getAllowedApiKeysList().stream().map(studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey::of).toList());
                }
                case METADATA_TOPOLOGY: {
                    var m=wire.getMetadataTopology();return new studio.goodlabs.kafka.kestrel.domain.assertion.MetadataTopologyOracle(binding.apply(m.getActor()),ref(m.getAction()),binding.apply(m.getTopic()),binding.apply(m.getWitness()));
                }
                case LOG_VALUES: {
                    var l=wire.getLogValues(); return new LogValuesOracle(binding.apply(l.getWitness()),partitionOf(l.hasPartition(),l.getPartition(),binding),l.getRequiredList().stream().map(binding).toList(),l.getOptionalValuesList().stream().map(binding).collect(java.util.stream.Collectors.toSet()),l.getUnorderedRequired());
                }
                case TRANSACTION_PROTOCOL: {
                    var x=wire.getTransactionProtocol(); if(!x.hasCommit()) throw new IllegalArgumentException("missing transaction protocol intent");
                    return new studio.goodlabs.kafka.kestrel.domain.assertion.TransactionProtocolOracle(binding.apply(x.getTransactionalId()),partitionOf(x.hasPartition(),x.getPartition(),binding),binding.apply(x.getGroup()),binding.apply(x.getFrom()),binding.apply(x.getTo()),x.getImplicit(),x.getInitial(),x.getCommit(),x.getOffsetCommit());
                }
                case GROUP_TRAFFIC: {
                    var g=wire.getGroupTraffic(); var expectations=new java.util.ArrayList<GroupTrafficOracle.Expected>();
                    for(var e:g.getExpectationsList()) {
                        if(!e.hasApiKey() || !e.hasMinimum() || !e.hasMaximum()) throw new IllegalArgumentException("missing group traffic bounds");
                        expectations.add(new GroupTrafficOracle.Expected(e.getApiKey(),e.getMinimum(),e.getMaximum(),binding.apply(e.getCoordinatorWitness()),Set.copyOf(e.getErrorsList()),e.getSelectCoordinator()));
                    }
                    return new GroupTrafficOracle(binding.apply(g.getGroup()),binding.apply(g.getFrom()),binding.apply(g.getTo()),expectations,g.getOrderList(),g.getCoordinatorChanged(),g.getJoinBeforeSync());
                }
                case GROUP_MEMBERSHIP: {
                    var g=wire.getGroupMembership();
                    if(!g.hasCount() || g.getRelation()==RemoteProto.MembershipRelation.MEMBERSHIP_RELATION_UNSPECIFIED || g.getRelation()==RemoteProto.MembershipRelation.UNRECOGNIZED) throw new IllegalArgumentException("missing membership expectation");
                    return new GroupMembershipOracle(binding.apply(g.getGroup()),binding.apply(g.getWitness()),g.getCount(),binding.apply(g.getPrevious()),GroupMembershipOracle.Relation.valueOf(g.getRelation().name().substring("MEMBERSHIP_RELATION_".length())),binding.apply(g.getHeartbeatAfter()));
                }
                case TRANSACTION_REQUEST: {
                    var c=wire.getTransactionRequest();
                    if(!c.hasMinimum() || !c.hasMaximum()) throw new IllegalArgumentException("transaction request needs both bounds");
                    return new TransactionRequestOracle(requiredApi(c.hasApiKey(),c.getApiKey()),binding.apply(c.getTransactionalId()),
                            c.hasCommit()?Optional.of(c.getCommit()):Optional.empty(), binding.apply(c.getBeforeWitness()),c.getMinimum(),c.getMaximum(),
                            c.getRuleId().isEmpty()?Optional.empty():Optional.of(new RuleId(binding.apply(c.getRuleId()))),c.getFaultCount(),binding.apply(c.getAfterWitness()),c.hasFaultError()?OptionalInt.of(c.getFaultError()):OptionalInt.empty());
                }
                case COMPRESSION_RETRY: {
                    var x=wire.getCompressionRetry(); if(!x.hasOldBroker()) throw new IllegalArgumentException("missing old broker");
                    return new studio.goodlabs.kafka.kestrel.domain.assertion.CompressionRetryOracle(partitionOf(x.hasPartition(),x.getPartition(),binding),binding.apply(x.getBefore()),binding.apply(x.getAfter()),x.getCodec(),x.getOldBroker());
                }
                case PARTITIONED_OFFSET: {var x=wire.getPartitionedOffset();return new studio.goodlabs.kafka.kestrel.domain.assertion.PartitionedOffsetOracle(binding.apply(x.getActor()),ref(x.getAction()),x.getExpectedList().stream().map(ActorWorkloadCodec::partitionOffset).toList());}
                case BATCH_OFFSET_FETCH: {var x=wire.getBatchOffsetFetch();if(!x.hasBroker())throw new IllegalArgumentException("missing batch broker");return new studio.goodlabs.kafka.kestrel.domain.assertion.BatchOffsetFetchOracle(binding.apply(x.getActor()),ref(x.getAction()),partitionOf(x.hasPartition(),x.getPartition(),binding),x.getBroker(),binding.apply(x.getBefore()),binding.apply(x.getAfter()),x.getGroupsList().stream().map(ActorWorkloadCodec::groupOffset).map(g->new studio.goodlabs.kafka.kestrel.domain.kafka.GroupOffsetResult(binding.apply(g.group()),g.error(),g.offset())).toList(),x.hasFaultRuleId()?Optional.of(new RuleId(binding.apply(x.getFaultRuleId()))):Optional.empty(),x.hasPreviousWindow()?Optional.of(binding.apply(x.getPreviousWindow())):Optional.empty());}
                case TRANSACTION_PLACEMENT: {var x=wire.getTransactionPlacement();if(!x.hasBroker())throw new IllegalArgumentException("missing transaction placement broker");return new studio.goodlabs.kafka.kestrel.domain.assertion.TransactionPlacementOracle(binding.apply(x.getTransactionalId()),x.getBroker(),binding.apply(x.getBefore()),binding.apply(x.getAfter()));}
                case GROUP_PLACEMENT: {var x=wire.getGroupPlacement();if(!x.hasBroker())throw new IllegalArgumentException("missing group placement broker");return new CoordinatorPlacementOracle(binding.apply(x.getGroup()),x.getBroker(),binding.apply(x.getBefore()),binding.apply(x.getAfter()));}
                case GROUP_BINDING: {var x=wire.getGroupBinding();if(!x.hasBroker())throw new IllegalArgumentException("missing group binding broker");return new GroupBindingOracle(binding.apply(x.getActor()),ref(x.getAction()),binding.apply(x.getLookupActor()),ref(x.getLookup()),binding.apply(x.getGroup()),x.getBroker(),binding.apply(x.getBefore()),binding.apply(x.getAfter()));}
                case COORDINATOR_LOOKUP: {
                    var x=wire.getCoordinatorLookup();return new studio.goodlabs.kafka.kestrel.domain.assertion.CoordinatorLookupOracle(binding.apply(x.getActor()),ref(x.getAction()),binding.apply(x.getBefore()),binding.apply(x.getAfter()),ActorWorkloadCodec.coordinatorKind(x.getKind()),x.getVersion(),ActorWorkloadCodec.coordinatorKeys(x.getKeysList()).stream().map(k->new studio.goodlabs.kafka.kestrel.domain.kafka.CoordinatorKey(binding.apply(k.key()),k.expectedError())).toList(),x.hasFaultRuleId()?Optional.of(new RuleId(binding.apply(x.getFaultRuleId()))):Optional.empty());
                }
                case COORDINATOR_INIT: {
                    var x=wire.getCoordinatorInit();if(!x.hasExpectedError())throw new IllegalArgumentException("missing InitProducerID expected error");return new studio.goodlabs.kafka.kestrel.domain.assertion.CoordinatorInitOracle(binding.apply(x.getActor()),ref(x.getAction()),binding.apply(x.getBefore()),binding.apply(x.getAfter()),ref(x.getLookup()),binding.apply(x.getKey()),ActorWorkloadCodec.coordinatorRoute(x.getRoute()),x.getExpectedError());
                }
                case COORDINATOR_MOVED: {var x=wire.getCoordinatorMoved();return new studio.goodlabs.kafka.kestrel.domain.assertion.CoordinatorMovedOracle(binding.apply(x.getTransactionalId()),binding.apply(x.getBefore()),binding.apply(x.getAfter()));}
                case TRANSACTION_COORDINATOR_RECOVERY: {
                    var x=wire.getTransactionCoordinatorRecovery();
                    return new studio.goodlabs.kafka.kestrel.domain.assertion.TransactionCoordinatorRecoveryOracle(binding.apply(x.getTransactionalId()),binding.apply(x.getBefore()),binding.apply(x.getMoved()),binding.apply(x.getAfter()),new RuleId(binding.apply(x.getRuleId())));
                }
                case COORDINATOR_ROUTE: {
                    var x=wire.getCoordinatorRoute();
                    return new studio.goodlabs.kafka.kestrel.domain.assertion.CoordinatorRouteOracle(binding.apply(x.getKey()),x.getTransactional(),binding.apply(x.getTopology()),binding.apply(x.getFrom()),binding.apply(x.getTo()),Set.copyOf(x.getApisList()));
                }
                case CONTROLLER_CREATE: {var x=wire.getControllerCreate();if(!x.hasReceiving()||!x.hasNativeController())throw new IllegalArgumentException("missing controller route");return new studio.goodlabs.kafka.kestrel.domain.assertion.ControllerCreateOracle(binding.apply(x.getActor()),ref(x.getAction()),binding.apply(x.getBefore()),binding.apply(x.getAfter()),x.getReceiving(),x.getNativeController());}
                case NEGOTIATED_VERSIONS: {var x=wire.getNegotiatedVersions();return new studio.goodlabs.kafka.kestrel.domain.assertion.NegotiatedVersionsOracle(binding.apply(x.getActor()),ref(x.getAction()),binding.apply(x.getBefore()),binding.apply(x.getAfter()),x.getApi(),x.getMinimumHighest());}
                case METADATA_PIPELINE: {var x=wire.getMetadataPipeline();return new studio.goodlabs.kafka.kestrel.domain.assertion.MetadataPipelineOracle(new RuleId(binding.apply(x.getRuleId())),binding.apply(x.getHead()),x.hasBystander()?Optional.of(binding.apply(x.getBystander())):Optional.empty());}
                case MEMBER_REQUEST: {var x=wire.getMemberRequest();if(!x.hasErrorCode())throw new IllegalArgumentException("missing member error expectation");return new studio.goodlabs.kafka.kestrel.domain.assertion.MemberRequestOracle(binding.apply(x.getGroup()),binding.apply(x.getActor()),ref(x.getAction()),x.getApi(),x.getErrorCode(),binding.apply(x.getBefore()),binding.apply(x.getAfter()),binding.apply(x.getMemberWitness()),binding.apply(x.getGenerationWitness()),binding.apply(x.getJoinedWitness()));}
                case HELD_MEMBER_RESPONSE: {var x=wire.getHeldMemberResponse();if(!x.hasReplacement())throw new IllegalArgumentException("missing replacement expectation");return new studio.goodlabs.kafka.kestrel.domain.assertion.HeldMemberResponseOracle(binding.apply(x.getGroup()),new RuleId(binding.apply(x.getRuleId())),binding.apply(x.getActor()),ref(x.getAction()),x.getApi(),binding.apply(x.getRemover()),ref(x.getRemoval()),binding.apply(x.getBefore()),binding.apply(x.getHeld()),binding.apply(x.getRemoved()),binding.apply(x.getReleaseAfter()),binding.apply(x.getAfter()),x.getReplacement());}
                case PROTOCOL_PROBE: {var x=wire.getProtocolProbe();if(!x.hasExchange())throw invalid("missing protocol pair");return new studio.goodlabs.kafka.kestrel.domain.assertion.ProtocolProbeOracle(studio.goodlabs.kafka.kestrel.definition.internal.ProtocolProbeCodec.decode(x.getExchange()).expectation(),ref(x.getAction()));}
                case SCOPED_TOPIC: {var x=wire.getScopedTopic();var expected=new TreeMap<String,Integer>();for(var e:ScopedTopicReports.verdicts(x.getExpectedList()).entrySet())if(expected.put(binding.apply(e.getKey()),e.getValue())!=null)throw invalid("duplicate bound topic");return new studio.goodlabs.kafka.kestrel.domain.assertion.ScopedTopicOracle(binding.apply(x.getActor()),ref(x.getAction()),expected);}
                case SHARE_COORDINATOR: {var x=wire.getShareCoordinator();if(!x.hasKey())throw invalid("missing share key");var key=StateQueryCodec.shareKey(x.getKey());return new studio.goodlabs.kafka.kestrel.domain.assertion.ShareCoordinatorOracle(binding.apply(x.getActor()),ref(x.getAction()),new studio.goodlabs.kafka.kestrel.domain.kafka.ShareCoordinatorKey(binding.apply(key.group()),binding.apply(key.topic()),key.partition()),binding.apply(x.getBefore()),binding.apply(x.getAfter()));}
                case OVERLAPPING_INIT: {var x=wire.getOverlappingInit();return new studio.goodlabs.kafka.kestrel.domain.assertion.OverlappingInitOracle(new RuleId(binding.apply(x.getRule())),binding.apply(x.getTransactionalId()),partitionOf(x.hasPartition(),x.getPartition(),binding),binding.apply(x.getOldActor()),ref(x.getOld()),binding.apply(x.getNewActor()),ref(x.getNew()),ref(x.getProbe()),binding.apply(x.getHeld()),binding.apply(x.getInitialized()),binding.apply(x.getCommitted()),binding.apply(x.getLate()),binding.apply(x.getProbed()),binding.apply(x.getEnd()),binding.apply(x.getOldState()),binding.apply(x.getNewState()));}
                case DEPARTED_COMMIT: {var x=wire.getDepartedCommit();return new studio.goodlabs.kafka.kestrel.domain.assertion.DepartedCommitOracle(new RuleId(binding.apply(x.getHeldRule())),new RuleId(binding.apply(x.getRejectRule())),binding.apply(x.getOldActor()),ref(x.getDeparted()),binding.apply(x.getFreshActor()),ref(x.getFetchA()),ref(x.getFetchB()),ref(x.getReject()),binding.apply(x.getGroupA()),binding.apply(x.getGroupB()),partitionOf(x.hasPartition(),x.getPartition(),binding),x.getCommitted(),binding.apply(x.getHeldWitness()),binding.apply(x.getFinalA()),binding.apply(x.getFinalB()));}
                case TOPIC_ID_FETCH: {var x=wire.getTopicIdFetch();if(!x.hasErrorCode())throw new IllegalArgumentException("missing Fetch code");return new studio.goodlabs.kafka.kestrel.domain.assertion.TopicIdFetchOracle(binding.apply(x.getActor()),ref(x.getAction()),partitionOf(x.hasPartition(),x.getPartition(),binding),binding.apply(x.getSource()),binding.apply(x.getCurrent()),binding.apply(x.getBefore()),binding.apply(x.getAfter()),x.getErrorCode(),x.hasHighWatermark()?OptionalLong.of(x.getHighWatermark()):OptionalLong.empty(),x.getRequireRecords(),x.getRequiredToken());}
                case RAW_DISCONNECT: {var x=wire.getRawDisconnect();if(!x.hasResponseError())throw new IllegalArgumentException("missing raw response error");return new studio.goodlabs.kafka.kestrel.domain.assertion.RawDisconnectOracle(new RuleId(binding.apply(x.getRuleId())),binding.apply(x.getActor()),ref(x.getAction()),partitionOf(x.hasPartition(),x.getPartition(),binding),binding.apply(x.getBefore()),binding.apply(x.getCompleted()),binding.apply(x.getAfter()),x.getResponseError(),x.getTimeoutMillis());}
                case WIRE_ACKS: {var x=wire.getWireAcks();if(!x.hasBroker() || !x.hasAcks() || !x.hasUnavailable())throw new IllegalArgumentException("missing exact acknowledgment assertion policy");return new studio.goodlabs.kafka.kestrel.domain.assertion.WireAcksOracle(binding.apply(x.getActor()),ref(x.getAction()),binding.apply(x.getBefore()),binding.apply(x.getAfter()),partitionOf(x.hasPartition(),x.getPartition(),binding),x.getBroker(),x.getVersion(),x.getAcks(),x.getUnavailable());}
                case TRANSACTION_RESOLUTION: {var x=wire.getTransactionResolution();var logs=x.getLogsList().stream().map(l->new studio.goodlabs.kafka.kestrel.domain.assertion.TransactionResolutionOracle.Log(binding.apply(l.getWitness()),partitionOf(l.hasPartition(),l.getPartition(),binding),l.getCommittedList(),l.getUncommittedList())).toList();var o=x.getOffset();return new studio.goodlabs.kafka.kestrel.domain.assertion.TransactionResolutionOracle(binding.apply(x.getActor()),ref(x.getAction()),logs,x.hasOffset()?Optional.of(new studio.goodlabs.kafka.kestrel.domain.assertion.TransactionResolutionOracle.Offset(binding.apply(o.getWitness()),binding.apply(o.getGroup()),partitionOf(o.hasPartition(),o.getPartition(),binding),o.getCommittedOffset())):Optional.empty());}
                case GROUP_MOVE_TRIGGER: {var x=wire.getGroupMoveTrigger();return new studio.goodlabs.kafka.kestrel.domain.assertion.GroupMoveTriggerOracle(binding.apply(x.getGroup()),x.getApi(),binding.apply(x.getBefore()),binding.apply(x.getAfter()),new RuleId(binding.apply(x.getRuleId())));}
                case TRANSACTION_CLOSED: {var x=wire.getTransactionClosed();return new studio.goodlabs.kafka.kestrel.domain.assertion.TransactionClosedOracle(binding.apply(x.getWitness()),binding.apply(x.getTransactionalId()));}
                case APPLIED_RESPONSE: {var x=wire.getAppliedResponse();if(!x.hasBroker() || !x.hasApiKey())throw new IllegalArgumentException("missing applied-response fields");return new studio.goodlabs.kafka.kestrel.domain.assertion.AppliedResponseOracle(new RuleId(binding.apply(x.getRuleId())),KafkaApiKey.of(x.getApiKey()),partitionOf(x.hasPartition(),x.getPartition(),binding),binding.apply(x.getBefore()),binding.apply(x.getAfter()),x.getBroker(),x.hasVersion()?OptionalInt.of(x.getVersion()):OptionalInt.empty());}
                case BATCH_PRODUCE: {var x=wire.getBatchProduce();if(!x.hasBroker() || !x.hasAcks() || x.getPartitionsCount()!=new java.util.HashSet<>(x.getPartitionsList()).size())throw new IllegalArgumentException("missing or duplicate batch assertion fields");return new studio.goodlabs.kafka.kestrel.domain.assertion.BatchProduceOracle(binding.apply(x.getActor()),ref(x.getAction()),binding.apply(x.getBefore()),binding.apply(x.getAfter()),x.getBroker(),x.getVersion(),x.getAcks(),x.getPartitionsList().stream().map(p->partitionOf(true,p,binding)).collect(java.util.stream.Collectors.toSet()));}
                case KEYED_LOG: {var x=wire.getKeyedLog();return new KeyedLogOracle(binding.apply(x.getActor()),x.getProduceList().stream().map(RemoteScenarios::ref).toList(),binding.apply(x.getTopic()),x.getLogWitnessesList().stream().map(binding).toList());}
                case BROKER_LIFECYCLE: {var x=wire.getBrokerLifecycle();if(!x.hasChangedBroker() || !x.hasOldLeader() || !x.hasNewLeader())throw new IllegalArgumentException("missing broker lifecycle identities");var kind=switch(x.getKind()){case KIND_ADD->studio.goodlabs.kafka.kestrel.domain.assertion.BrokerLifecycleOracle.Kind.ADD;case KIND_REPLACE->studio.goodlabs.kafka.kestrel.domain.assertion.BrokerLifecycleOracle.Kind.REPLACE;case KIND_RETIRE->studio.goodlabs.kafka.kestrel.domain.assertion.BrokerLifecycleOracle.Kind.RETIRE;default->throw new IllegalArgumentException("missing broker lifecycle kind");};return new studio.goodlabs.kafka.kestrel.domain.assertion.BrokerLifecycleOracle(partitionOf(x.hasPartition(),x.getPartition(),binding),x.getChangedBroker(),x.getOldLeader(),x.getNewLeader(),kind,binding.apply(x.getBefore()),binding.apply(x.getAbsent()),binding.apply(x.getReady()),binding.apply(x.getRecovered()),binding.apply(x.getTerminal()));}
                case CONNECTION_REJECTION: {var x=wire.getConnectionRejection();if(!x.hasBroker())throw new IllegalArgumentException("missing rejection broker");return new studio.goodlabs.kafka.kestrel.domain.assertion.ConnectionRejectionOracle(binding.apply(x.getBefore()),binding.apply(x.getAfter()),x.getBroker(),x.getMinimum());}
                case FAULT_RESULT: {var x=wire.getFaultResult();if(!x.hasApiKey())throw new IllegalArgumentException("missing fault result API");var phase=switch(x.getPhase()){case REQUEST_PHASE_BEFORE_APPLY -> studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase.BEFORE_APPLY;case REQUEST_PHASE_AFTER_APPLY_BEFORE_RESPONSE -> studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase.AFTER_APPLY_BEFORE_RESPONSE;case REQUEST_PHASE_BEFORE_SEND -> studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase.BEFORE_SEND;default -> throw new IllegalArgumentException("missing fault result phase");};return new studio.goodlabs.kafka.kestrel.domain.assertion.FaultResultOracle(new RuleId(binding.apply(x.getRuleId())),KafkaApiKey.of(x.getApiKey()),phase,x.hasPartition()?Optional.of(partitionOf(true,x.getPartition(),binding)):Optional.empty(),x.hasErrorCode()?OptionalInt.of(x.getErrorCode()):OptionalInt.empty());}
                case GROUP_RESPONSE: {var x=wire.getGroupResponse();if(!x.hasErrorCode())throw new IllegalArgumentException("missing group response error code");return new studio.goodlabs.kafka.kestrel.domain.assertion.GroupResponseOracle(binding.apply(x.getGroup()),binding.apply(x.getBefore()),binding.apply(x.getAfter()),binding.apply(x.getRoute()),x.getApisList(),x.getErrorCode(),x.getForbiddenAfterList());}
                case GROUP_OUTAGE: {var x=wire.getGroupOutage();return new studio.goodlabs.kafka.kestrel.domain.assertion.GroupOutageOracle(binding.apply(x.getGroup()),binding.apply(x.getBefore()),binding.apply(x.getExpired()),binding.apply(x.getRoute()));}
                case LEADER_EPOCH_HISTORY: {var x=wire.getLeaderEpochHistory();if(!x.hasBroker())throw new IllegalArgumentException("missing epoch broker");return new studio.goodlabs.kafka.kestrel.domain.assertion.LeaderEpochHistoryOracle(binding.apply(x.getActor()),partitionOf(x.hasPartition(),x.getPartition(),binding),ref(x.getBeforeRef()),ref(x.getAfterRef()),binding.apply(x.getBefore()),binding.apply(x.getAfter()),binding.apply(x.getThrough()),x.getBroker(),x.getRequests());}
                case FETCH_FORGOTTEN: {var x=wire.getFetchForgotten();if(!x.hasBroker())throw new IllegalArgumentException("missing Fetch broker");return new studio.goodlabs.kafka.kestrel.domain.assertion.FetchForgottenOracle(partitionOf(x.hasPartition(),x.getPartition(),binding),x.getBroker(),binding.apply(x.getBefore()),binding.apply(x.getAfter()),x.getMinimumForgotten());}
                case FETCH_SESSION_MOVE: {var x=wire.getFetchSessionMove();if(!x.hasOldBroker() || !x.hasNewBroker())throw new IllegalArgumentException("missing Fetch broker");return new studio.goodlabs.kafka.kestrel.domain.assertion.FetchSessionMoveOracle(partitionOf(x.hasPartition(),x.getPartition(),binding),x.getOldBroker(),x.getNewBroker(),binding.apply(x.getBefore()),binding.apply(x.getAfter()),binding.apply(x.getThrough()),new RuleId(binding.apply(x.getRuleId())));}
                case FETCH_LEADER_TRANSITION: {
                    var x=wire.getFetchLeaderTransition(); if(!x.hasOldBroker() || !x.hasNewBroker()) throw new IllegalArgumentException("missing transition brokers");
                    return new studio.goodlabs.kafka.kestrel.domain.assertion.FetchLeaderTransitionOracle(partitionOf(x.hasPartition(),x.getPartition(),binding),x.getOldBroker(),x.getNewBroker(),binding.apply(x.getBefore()),binding.apply(x.getAfter()),x.getRequireFreshSuccessor(),x.hasHeldResponseRuleId()?Optional.of(new RuleId(binding.apply(x.getHeldResponseRuleId()))):Optional.empty());
                }
                case NATIVE_PRODUCER_IDENTITY: {
                    var x=wire.getNativeProducerIdentity();
                    return new studio.goodlabs.kafka.kestrel.domain.assertion.NativeProducerIdentityOracle(partitionOf(x.hasPartition(),x.getPartition(),binding),binding.apply(x.getTransactionalId()),binding.apply(x.getActor()),ref(x.getAction()),binding.apply(x.getBefore()),binding.apply(x.getAfter()),x.getBatchCount());
                }
                case FETCH_SESSION_WINDOWS: {
                    var x=wire.getFetchSessionWindows();if(!x.hasBroker())throw new IllegalArgumentException("missing Fetch lifetimes broker");
                    return new studio.goodlabs.kafka.kestrel.domain.assertion.FetchSessionWindowsOracle(partitionOf(x.hasPartition(),x.getPartition(),binding),x.getBroker(),x.getWindowsList().stream().map(w->new studio.goodlabs.kafka.kestrel.domain.assertion.FetchSessionWindowsOracle.Window(binding.apply(w.getStart()),binding.apply(w.getEnd()),w.getMinimumConnections())).toList());
                }
                case FETCH_SESSION: {
                    var x=wire.getFetchSession(); if(!x.hasBroker()) throw new IllegalArgumentException("missing Fetch session broker");
                    return new studio.goodlabs.kafka.kestrel.domain.assertion.FetchSessionOracle(x.getBroker(),x.hasFaultRuleId()?Optional.of(new RuleId(binding.apply(x.getFaultRuleId()))):Optional.empty(),x.hasErrorCode()?java.util.OptionalInt.of(x.getErrorCode()):java.util.OptionalInt.empty());
                }
                case PARTITION_RESPONSE_WINDOW: {
                    var x=wire.getPartitionResponseWindow(); if(!x.hasCode()) throw new IllegalArgumentException("missing response code");
                    return new studio.goodlabs.kafka.kestrel.domain.assertion.PartitionResponseWindowOracle(requiredApi(x.hasApiKey(),x.getApiKey()),partitionOf(x.hasPartition(),x.getPartition(),binding),binding.apply(x.getBefore()),binding.apply(x.getAfter()),x.hasBroker()?java.util.OptionalInt.of(x.getBroker()):java.util.OptionalInt.empty(),x.getCode(),x.getMinimum(),x.hasMaximum()?x.getMaximum():Integer.MAX_VALUE,x.hasGroup()?Optional.of(binding.apply(x.getGroup())):Optional.empty());
                }
                case PARTITION_TRAFFIC: {
                    var x=wire.getPartitionTraffic(); if(!x.hasMinimum() || !x.hasMaximum()) throw new IllegalArgumentException("missing partition traffic bounds");
                    return new studio.goodlabs.kafka.kestrel.domain.assertion.PartitionTrafficOracle(requiredApi(x.hasApiKey(),x.getApiKey()),partitionOf(x.hasPartition(),x.getPartition(),binding),binding.apply(x.getBefore()),binding.apply(x.getAfter()),x.getMinimum(),x.getMaximum(),x.hasBroker()?java.util.OptionalInt.of(x.getBroker()):java.util.OptionalInt.empty(),x.getAllAcks(),Set.copyOf(x.getRequiredCodesList()),x.getSelectBroker());
                }
                case PRODUCER_REINITIALIZATION: {
                    var x=wire.getProducerReinitialization();
                    return new studio.goodlabs.kafka.kestrel.domain.assertion.ProducerReinitializationOracle(partitionOf(x.hasPartition(),x.getPartition(),binding),new RuleId(binding.apply(x.getRuleId())),binding.apply(x.getBefore()),binding.apply(x.getAfter()),x.getMaxAttempts(),x.getCold());
                }
                case PARTITION_REQUEST_WINDOW: {
                    var c=wire.getPartitionRequestWindow();
                    if(!c.hasMinimum() || !c.hasMaximum()) throw new IllegalArgumentException("request window needs both bounds");
                    return new PartitionRequestWindowOracle(requiredApi(c.hasApiKey(),c.getApiKey()),partitionOf(c.hasPartition(),c.getPartition(),binding),
                            binding.apply(c.getBefore()),binding.apply(c.getAfter()),c.getMinimum(),c.getMaximum());
                }
                case GROUP_RECOVERY: {
                    RemoteProto.GroupRecoveryAssertion group = wire.getGroupRecovery();
                    if (group.getAfter().isBlank()) {
                        throw new IllegalArgumentException("it must name the witness taken after");
                    }
                    if (!group.hasMinimumMembers() || group.getMinimumMembers() < 1) {
                        throw new IllegalArgumentException("minimum_members must be stated and at least 1 (not set is not 0)");
                    }
                    Set<TopicPartition> assigned = new LinkedHashSet<>();
                    for (RemoteProto.TopicPartitionRef ref : group.getAssignedList()) {
                        assigned.add(partitionOf(true, ref, binding));
                    }
                    if (assigned.isEmpty()) {
                        throw new IllegalArgumentException("it must name the partitions that must be assigned");
                    }
                    return new GroupRecoveryOracle(binding.apply(group.getAfter()),
                            group.hasBefore() ? Optional.of(binding.apply(group.getBefore())) : Optional.empty(), assigned,
                            group.getMinimumMembers());
                }
                case TRANSACTION_VISIBILITY: {
                    RemoteProto.TransactionVisibilityAssertion visibility = wire.getTransactionVisibility();
                    if (visibility.getDuring().isBlank() || visibility.getAfter().isBlank()) {
                        throw new IllegalArgumentException("it must name the witness taken during and the one taken after");
                    }
                    return new TransactionVisibilityOracle(binding.apply(visibility.getDuring()), binding.apply(visibility.getAfter()),
                            partitionOf(visibility.hasPartition(), visibility.getPartition(), binding));
                }
                default:
                    throw new IllegalArgumentException("it states no assertion kind");
            }
        } catch (IllegalArgumentException | NullPointerException bad) {
            throw invalid("assertion " + number + ": " + bad.getMessage());
        }
    }

    private static List<String> names(List<String> wire, UnaryOperator<String> binding) {
        List<String> names = new ArrayList<>();
        wire.forEach(name -> names.add(binding.apply(name)));
        return names;
    }

    private static KafkaApiKey requiredApi(boolean set, int value) {
        if (!set) {
            throw new IllegalArgumentException("api_key must be stated (0 is Produce, so not set is not 0)");
        }
        return KafkaApiKey.of(value);
    }

    private static Comparison comparison(String name, boolean atLeast, boolean atMost, boolean exactly) {
        if (atLeast) {
            return Comparison.AT_LEAST;
        } else if (atMost) {
            return Comparison.AT_MOST;
        } else if (exactly) {
            return Comparison.EXACTLY;
        }
        throw new IllegalArgumentException("a comparison states at least, at most or exactly (got " + name + ")");
    }

    private static Comparison stateComparison(RemoteProto.StateComparison wire) {
        return comparison(wire.name(), wire == RemoteProto.StateComparison.STATE_COMPARISON_AT_LEAST,
                wire == RemoteProto.StateComparison.STATE_COMPARISON_AT_MOST, wire == RemoteProto.StateComparison.STATE_COMPARISON_EXACTLY);
    }


    private static StateInvariant invariant(RemoteProto.StateInvariantSpec spec, UnaryOperator<String> binding) {
        switch (spec.getKindCase()) {
            case TOPIC_IDENTITY_UNCHANGED: { var t=spec.getTopicIdentityUnchanged(); return new StateInvariant.TopicIdentityUnchanged(binding.apply(t.getBefore()),binding.apply(t.getAfter()),binding.apply(t.getTopic())); }
            case LEADER_IS: {var x=spec.getLeaderIs();if(!x.hasBroker())throw new IllegalArgumentException("missing leader");return new StateInvariant.LeaderIs(binding.apply(x.getWitness()),partitionOf(x.hasPartition(),x.getPartition(),binding),x.getBroker());}
            case OPEN_CONNECTIONS: { var c=spec.getOpenConnections(); if(!c.hasBroker() || !c.hasValue()) throw new IllegalArgumentException("open connection invariant requires broker and value"); return new StateInvariant.OpenConnections(binding.apply(c.getWitness()),c.getBroker(),stateComparison(c.getComparison()),c.getValue()); }
            case TOPIC_LAYOUT: { var t=spec.getTopicLayout(); return new StateInvariant.TopicLayout(binding.apply(t.getWitness()),binding.apply(t.getTopic()),t.hasPartitions()?java.util.OptionalInt.of(t.getPartitions()):java.util.OptionalInt.empty()); }
            case END_OFFSET: {
                RemoteProto.EndOffsetInvariant end = spec.getEndOffset();
                if (!end.hasValue()) {
                    throw new IllegalArgumentException("an end offset invariant must state its value (0 is a real claim, so not set is not 0)");
                }
                return new StateInvariant.EndOffset(binding.apply(end.getWitness()), partitionOf(end.hasPartition(), end.getPartition(), binding),
                        stateComparison(end.getComparison()), end.getValue());
            }
            case COMMITTED_OFFSET: {
                RemoteProto.CommittedOffsetInvariant committed = spec.getCommittedOffset();
                if (!committed.hasValue()) {
                    throw new IllegalArgumentException("a committed offset invariant must state its value (0 is a real claim, so not set is not 0)");
                }
                return new StateInvariant.CommittedOffset(binding.apply(committed.getWitness()),
                        partitionOf(committed.hasPartition(), committed.getPartition(), binding), stateComparison(committed.getComparison()),
                        committed.getValue());
            }
            case COMMITTED_ABSENT: {
                RemoteProto.CommittedAbsentInvariant absent = spec.getCommittedAbsent();
                return new StateInvariant.CommittedAbsent(binding.apply(absent.getWitness()),
                        partitionOf(absent.hasPartition(), absent.getPartition(), binding));
            }
            case COMMITTED_NOT_BEYOND_END: {
                RemoteProto.CommittedNotBeyondEndInvariant beyond = spec.getCommittedNotBeyondEnd();
                return new StateInvariant.CommittedNotBeyondEnd(binding.apply(beyond.getCommittedWitness()), binding.apply(beyond.getOffsetsWitness()),
                        partitionOf(beyond.hasPartition(), beyond.getPartition(), binding));
            }
            case OFFSETS_NEVER_REGRESSED: {
                RemoteProto.OffsetsNeverRegressedInvariant regressed = spec.getOffsetsNeverRegressed();
                return new StateInvariant.OffsetsNeverRegressed(binding.apply(regressed.getBefore()), binding.apply(regressed.getAfter()),
                        partitionOf(regressed.hasPartition(), regressed.getPartition(), binding));
            }
            default:
                throw new IllegalArgumentException("an invariant states no kind");
        }
    }

    // ---- mutations ----------------------------------------------------------------------------------------------------

    static ClusterMutation mutation(String label, RemoteProto.MutateStep wire) {
        return mutation(label, wire, false);
    }


    /**
     * The mutation a step states. A step that carries a secret (a SCRAM password, a TLS private key) is decoded only when {@code secrets}
     * is true, which is the direct {@code ExecuteMutation} call: a portable scenario definition never carries one (#205), and the text of
     * the refusal names neither the user nor the value.
     */
    static ClusterMutation mutation(String label, RemoteProto.MutateStep wire, boolean secrets) {
        try {
            return studio.goodlabs.kafka.kestrel.definition.internal.MutationCodec.decode(label, wire, secrets);
        } catch (IllegalArgumentException bad) {
            throw invalid(bad.getMessage());
        }
    }

    private static io.grpc.StatusRuntimeException invalid(String hint) {
        return RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT, hint);
    }

    // ---- outcomes -----------------------------------------------------------------------------------------------------

    /** The wire kind of every outcome of the domain. A test enumerates the sealed hierarchy against this map. */
    static final Map<Class<? extends ScenarioOutcome>, RemoteProto.RunOutcomeKind> KINDS = Map.of(
            ScenarioOutcome.Passed.class, RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_PASSED,
            ScenarioOutcome.Failed.class, RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_FAILED,
            ScenarioOutcome.Unsupported.class, RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_UNSUPPORTED,
            ScenarioOutcome.Inapplicable.class, RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_INAPPLICABLE,
            ScenarioOutcome.Invalid.class, RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_INVALID,
            ScenarioOutcome.Cancelled.class, RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_CANCELLED,
            ScenarioOutcome.InfrastructureError.class, RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_INFRASTRUCTURE_ERROR);

    /**
     * The wire outcome. The assertions of a pass or a conclusive failure are its verdict ({@code assertions}); what had been
     * decided when a cancelled or an infrastructure-error run ended is a diagnostic only ({@code diagnostic_assertions}), so a
     * reader that reads the verdict field never takes it for one, and an assertion that never ran is never invented. An outcome of a kind this mapping does not know is never mapped to anything but an infrastructure
     * error that says so: it is not a pass and not silently another kind.
     */
    static RemoteProto.RunOutcome toWire(ScenarioOutcome outcome) {
        RemoteProto.RunOutcomeKind kind = KINDS.get(outcome.getClass());
        if (kind == null) {
            return RemoteProto.RunOutcome.newBuilder()
                    .setKind(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_INFRASTRUCTURE_ERROR)
                    .setDetail("the run ended in " + outcome.getClass().getSimpleName() + ", an outcome this host does not map")
                    .build();
        }
        RemoteProto.RunOutcome.Builder wire = RemoteProto.RunOutcome.newBuilder().setKind(kind);
        if (outcome instanceof ScenarioOutcome.Passed passed) {
            passed.assertions().forEach(result -> wire.addAssertions(assertion(result)));
        } else if (outcome instanceof ScenarioOutcome.Failed failed) {
            wire.setDetail(failed.reason() + (failed.detail().isEmpty() ? "" : ": " + failed.detail()));
            failed.assertions().forEach(result -> wire.addAssertions(assertion(result)));
        } else if (outcome instanceof ScenarioOutcome.Unsupported unsupported) {
            wire.setDetail(unsupported.stage() + (unsupported.detail().isEmpty() ? "" : ": " + unsupported.detail()));
            unsupported.missing().stream().map(CapabilityId::value).sorted().forEach(wire::addMissingCapabilityIds);
        } else if (outcome instanceof ScenarioOutcome.Inapplicable inapplicable) {
            wire.setDetail(inapplicable.detail());
        } else if (outcome instanceof ScenarioOutcome.Invalid invalid) {
            wire.setDetail(invalid.detail());
        } else if (outcome instanceof ScenarioOutcome.Cancelled cancelled) {
            wire.setDetail(cancelled.detail());
            cancelled.assertions().forEach(result -> wire.addDiagnosticAssertions(assertion(result)));
        } else if (outcome instanceof ScenarioOutcome.InfrastructureError error) {
            wire.setDetail(error.detail());
            error.assertions().forEach(result -> wire.addDiagnosticAssertions(assertion(result)));
        }
        return wire.build();
    }

    private static RemoteProto.AssertionOutcome assertion(AssertionResult result) {
        return RemoteProto.AssertionOutcome.newBuilder()
                .setName(result.assertion()).setPassed(result.passed()).setDetail(result.detail()).build();
    }

    /** What became of each step, as the wire states it. */
    static List<RemoteProto.StepStatus> stepsToWire(List<StepResult> steps) {
        List<RemoteProto.StepStatus> wire = new ArrayList<>();
        for (StepResult step : steps) {
            wire.add(RemoteProto.StepStatus.newBuilder()
                    .setPath(step.path()).setKind(step.kind()).setDetail(step.detail())
                    .setState(RemoteProto.StepState.valueOf("STEP_STATE_" + step.status().name())).build());
        }
        return wire;
    }

    /** The reference to a run's evidence, as the wire states it: summaries only, never event bodies or witness values. */
    static RemoteProto.EvidenceReference evidenceToWire(studio.goodlabs.kafka.kestrel.domain.outcome.EvidenceSummary evidence) {
        RemoteProto.TraceReference.Builder trace = RemoteProto.TraceReference.newBuilder()
                .setComplete(evidence.trace().complete()).setEvents(evidence.trace().events())
                .setFirstSequence(evidence.trace().firstSequence()).setLastSequence(evidence.trace().lastSequence());
        evidence.trace().byType().forEach(trace::putEventsByType);
        RemoteProto.EvidenceReference.Builder wire = RemoteProto.EvidenceReference.newBuilder().setTrace(trace);
        for (studio.goodlabs.kafka.kestrel.domain.outcome.EvidenceSummary.WitnessSummary w : evidence.witnesses()) {
            RemoteProto.WitnessReference.Builder witness = RemoteProto.WitnessReference.newBuilder()
                    .setName(w.name()).setKind(w.kind()).setProvenance(w.provenance())
                    .setAnswer(w.answer().equals("present") ? RemoteProto.WitnessAnswerKind.WITNESS_ANSWER_KIND_PRESENT
                            : w.answer().equals("unsupported") ? RemoteProto.WitnessAnswerKind.WITNESS_ANSWER_KIND_UNSUPPORTED
                            : RemoteProto.WitnessAnswerKind.WITNESS_ANSWER_KIND_UNAVAILABLE)
                    .setGuarantee(w.guarantee().equals("atomic-at-frontier") ? RemoteProto.StateGuarantee.STATE_GUARANTEE_ATOMIC_AT_FRONTIER
                            : w.guarantee().equals("at-least-frontier") ? RemoteProto.StateGuarantee.STATE_GUARANTEE_AT_LEAST_FRONTIER
                            : RemoteProto.StateGuarantee.STATE_GUARANTEE_UNORDERED);
            if (w.frontier().isPresent()) {
                witness.setFrontier(w.frontier().getAsLong());
            }
            wire.addWitnesses(witness);
        }
        return wire.build();
    }

    /**
     * The domain's observations of the workload, or {@code INVALID_ARGUMENT} for a report that does not state a complete claim.
     * The sent records and the readbacks are independent claims; a report may carry either or both, and at least one.
     */
    static WorkloadObservations report(RemoteProto.WorkloadReport wire) {
        try {
            var claims = new ArrayList<WorkloadObservations>();
            if (wire.getSemantics() != RemoteProto.DeliverySemantics.DELIVERY_SEMANTICS_UNSPECIFIED || wire.getRecordsCount() > 0
                    || wire.getReadbacksCount() == 0) {
                claims.add(sentRecords(wire));
            }
            if (wire.getReadbacksCount() > 0) claims.add(readbacks(wire));
            return claims.size() == 1 ? claims.get(0) : new studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservationBundle(claims);
        } catch (IllegalArgumentException | NullPointerException bad) {
            throw invalid("the workload report is not valid: " + bad.getMessage());
        }
    }

    private static studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation readIsolation(RemoteProto.ReadIsolation wire) {
        return switch (wire) {
            case READ_ISOLATION_READ_UNCOMMITTED -> studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation.READ_UNCOMMITTED;
            case READ_ISOLATION_READ_COMMITTED -> studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation.READ_COMMITTED;
            default -> throw new IllegalArgumentException("the read isolation is not stated");
        };
    }

    private static studio.goodlabs.kafka.kestrel.domain.assertion.ReadbackReport readbacks(RemoteProto.WorkloadReport wire) {
        var observations = new ArrayList<studio.goodlabs.kafka.kestrel.domain.assertion.ReadbackReport.Observation>();
        for (var observation : wire.getReadbacksList()) {
            var records = observation.getRecordsList().stream().map(r ->
                    new studio.goodlabs.kafka.kestrel.domain.assertion.ReadbackReport.ObservedRecord(r.getPartition(), r.getOffset(),
                            r.hasKey() ? r.getKey() : null, r.hasValue() ? r.getValue() : null)).toList();
            observations.add(new studio.goodlabs.kafka.kestrel.domain.assertion.ReadbackReport.Observation(observation.getPhase(),
                    readIsolation(observation.getIsolation()), records));
        }
        return new studio.goodlabs.kafka.kestrel.domain.assertion.ReadbackReport(observations);
    }

    private static KafkaWorkloadReport sentRecords(RemoteProto.WorkloadReport wire) {
        try {
            KafkaWorkloadReport.DeliverySemantics semantics;
            switch (wire.getSemantics()) {
                case DELIVERY_SEMANTICS_AT_LEAST_ONCE:
                    semantics = KafkaWorkloadReport.DeliverySemantics.AT_LEAST_ONCE;
                    break;
                case DELIVERY_SEMANTICS_EXACTLY_ONCE:
                    semantics = KafkaWorkloadReport.DeliverySemantics.EXACTLY_ONCE;
                    break;
                default:
                    throw new IllegalArgumentException("the report states no delivery semantics");
            }
            List<KafkaWorkloadReport.InputRecord> inputs = new ArrayList<>();
            for (RemoteProto.ReportedRecord record : wire.getRecordsList()) {
                if (!record.hasPartition()) {
                    throw new IllegalArgumentException("a reported record names its partition");
                }
                if (record.getPartition().getPartition() < 0 || record.getSends() < 1) {
                    throw new IllegalArgumentException("a reported record states a partition in range and was sent at least once");
                }
                inputs.add(new KafkaWorkloadReport.InputRecord(record.getIdentity(),
                        new TopicPartition(record.getPartition().getTopic(), record.getPartition().getPartition()), record.getSends(),
                        record.getAcknowledged()));
            }
            return new KafkaWorkloadReport(inputs, semantics);
        } catch (IllegalArgumentException | NullPointerException bad) {
            throw invalid("the workload report is not valid: " + bad.getMessage());
        }
    }

    /** The selection a run recorded, as the wire states it: the variant, the verdicts of its requirements and what it required. */
    static RemoteProto.RunVariantSelection selectionToWire(studio.goodlabs.kafka.kestrel.domain.outcome.VariantSelection selection, Plan plan) {
        RemoteProto.RunVariantSelection.Builder wire = RemoteProto.RunVariantSelection.newBuilder().setVariant(selection.variant())
                .addAllRequiredCapabilityIds(plan.capabilitiesOf(selection.variant()));
        selection.evidence().forEach(verdict -> wire.addEvidence(verdict.toString()));
        return wire.build();
    }

    static RemoteProto.RunOutcome infrastructure(String detail) {
        return RemoteProto.RunOutcome.newBuilder()
                .setKind(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_INFRASTRUCTURE_ERROR).setDetail(detail).build();
    }
}
