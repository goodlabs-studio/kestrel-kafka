package studio.goodlabs.kafka.kestrel.host.internal;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.OptionalLong;
import java.util.function.UnaryOperator;
import studio.goodlabs.kafka.kestrel.domain.assertion.Assertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.AssertionResult;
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
import studio.goodlabs.kafka.kestrel.domain.scenario.Fragment;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Steps;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateRequest;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;

/**
 * The mapping between the portable scenario definition of the remote API and the domain's {@link Scenario} and
 * {@link ScenarioOutcome} (D9, Proposed). No semantics live here beyond the representation rules of the schema: nothing is
 * defaulted (an unset step, assertion, count or version is refused {@code INVALID_ARGUMENT} before anything exists), a
 * schema version this host does not know is refused {@code UNSUPPORTED}, and every kind of outcome of the domain maps to one
 * kind of the wire, which a test enforces so that a new outcome kind fails the build instead of being mapped by accident.
 */
final class RemoteScenarios {

    /** The one schema version of the definition this host knows. */
    static final int SCHEMA_VERSION = 1;

    private RemoteScenarios() {}

    /** A definition decoded and checked: what to run, where, and its identity for idempotency. */
    record Plan(String backend, Map<String, String> options, Scenario scenario, boolean externalWorkload, String fingerprint,
            Set<String> barriers, RemoteProto.DefinitionProvenance provenance, List<RemoteProto.VariantCapabilities> variantCapabilities) {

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
     * Decodes a definition completely, or refuses it. Nothing here calls a backend: the backend's options are the backend's to
     * accept when the run starts, and a run whose options it refuses ends {@code INVALID}.
     *
     * @param backends the names the host's registry knows
     * @param holds whether this host serves the hold actions (a hold rule in an arm step is refused otherwise)
     */
    static Plan toPlan(RemoteProto.ScenarioDefinition definition, Set<String> backends, boolean holds) {
        if (definition.getSchemaVersion() == 0) {
            throw invalid("schema_version is required; this host knows version " + SCHEMA_VERSION);
        }
        if (definition.getSchemaVersion() != SCHEMA_VERSION) {
            throw RemoteErrors.unsupportedFeatures(List.of("scenario.schema.v" + Integer.toUnsignedString(definition.getSchemaVersion())));
        }
        if (definition.getName().isBlank()) {
            throw invalid("the scenario needs a name");
        }
        if (!backends.contains(definition.getBackend())) {
            throw invalid("no backend named '" + definition.getBackend() + "'; available: " + backends);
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
            cluster = HostCore.specification(definition.getCluster());
        } catch (IllegalArgumentException | NullPointerException bad) {
            throw invalid("the cluster is not valid: " + bad.getMessage());
        }
        List<Step> steps;
        List<Assertion> assertions = new ArrayList<>();
        List<ScenarioVariant> variants = new ArrayList<>();
        Map<String, String> bound = new TreeMap<>();
        ScenarioCompatibility compatibility;
        try {
            // Parameters, fragments and arguments are expanded here, once: the engine runs plain steps and has no variable.
            List<Fragment.Parameter> declared = parameters(definition.getParametersList());
            UnaryOperator<String> binding = Fragment.binding(declared, definition.getArgumentsMap());
            declared.forEach(parameter -> bound.put(parameter.name(), binding.apply("${" + parameter.name() + "}")));
            Decoder decoder = new Decoder(definition.getExternalWorkload(), holds, fragments(definition, holds), binding);
            if (definition.getVariantsCount() > 0 && definition.getStepsCount() > 0) {
                throw invalid("a definition with variants takes its steps from the selected variant: state no steps of its own");
            }
            steps = Steps.map(decoder.steps(definition.getStepsList(), "step", 0, true), binding);
            for (int i = 0; i < definition.getAssertionsCount(); i++) {
                assertions.add(assertion(i + 1, definition.getAssertions(i), binding));
            }
            Optional<String> composition = Steps.problem(steps);
            if (composition.isPresent()) {
                throw invalid("the steps are not valid: " + composition.get());
            }
            for (RemoteProto.VariantSpec variant : definition.getVariantsList()) {
                String where = "variant '" + variant.getName() + "'";
                List<Step> variantSteps = Steps.map(decoder.steps(variant.getStepsList(), where + " step", 0, true), binding);
                Optional<String> problem = Steps.problem(variantSteps);
                if (problem.isPresent()) {
                    throw invalid(where + ": the steps are not valid: " + problem.get());
                }
                List<RuntimePremise> premises = new ArrayList<>();
                for (RemoteProto.PremiseSpec premise : variant.getPremisesList()) {
                    premises.add(premise(where, premise));
                }
                variants.add(new ScenarioVariant(variant.getName(), requirements(where, variant.getApplicabilityList()), variantSteps, premises));
            }
            if (definition.hasClient() && !definition.getExternalWorkload()) {
                throw invalid("a client profile describes the external workload's client, and the run has no external workload");
            }
            ClientProfile client = definition.hasClient()
                    ? ClientProfile.declared(definition.getClient().getLibrary(),
                            definition.getClient().getModesList().stream().map(ClientProtocolMode::new).collect(java.util.stream.Collectors.toSet()))
                    : ClientProfile.undeclared();
            compatibility = new ScenarioCompatibility(requirements("the definition", definition.getRequirementsList()), client);
        } catch (IllegalArgumentException | NullPointerException bad) {
            throw invalid("the definition is not valid: " + bad.getMessage());
        }
        Scenario scenario;
        try {
            scenario = new Scenario(
                    definition.getName(), cluster, Set.of(), steps, assertions,
                    Duration.ofMillis(Integer.toUnsignedLong(definition.getDeadlineMillis())), compatibility, variants);
        } catch (IllegalArgumentException | NullPointerException bad) {
            throw invalid("the scenario is not valid: " + bad.getMessage());
        }
        List<RemoteProto.VariantCapabilities> variantCapabilities = new ArrayList<>();
        Set<String> union = new java.util.TreeSet<>();
        if (scenario.hasVariants()) {
            for (ScenarioVariant variant : scenario.variants()) {
                List<String> ids = capabilityIds(scenario.resolve(variant));
                variantCapabilities.add(RemoteProto.VariantCapabilities.newBuilder().setVariant(variant.name()).addAllRequiredCapabilityIds(ids).build());
                union.addAll(ids);
            }
        } else {
            union.addAll(capabilityIds(scenario));
        }
        String fingerprint = Fingerprint.ofRun(definition);
        RemoteProto.DefinitionProvenance provenance = RemoteProto.DefinitionProvenance.newBuilder()
                .setDigest("sha-256:" + fingerprint).setSchemaVersion(definition.getSchemaVersion()).setName(definition.getName())
                .setRevision(definition.getRevision()).putAllParameters(bound).addAllRequiredCapabilityIds(union).build();
        return new Plan(
                definition.getBackend(), new TreeMap<>(definition.getBackendOptionsMap()), scenario, definition.getExternalWorkload(),
                fingerprint, barriers(allSteps(steps, variants)), provenance, variantCapabilities);
    }

    private static List<String> capabilityIds(Scenario resolved) {
        return resolved.requiredCapabilities().stream().map(requirement -> requirement.id().value()).sorted().toList();
    }

    private static List<Step> allSteps(List<Step> steps, List<ScenarioVariant> variants) {
        List<Step> all = new ArrayList<>(steps);
        variants.forEach(variant -> all.addAll(variant.steps()));
        return all;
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

    /** The names of the external barriers the steps wait at. */
    private static Set<String> barriers(List<Step> steps) {
        java.util.Set<String> names = new java.util.TreeSet<>();
        for (Step step : Steps.flatten(steps)) {
            if (step instanceof Step.AwaitSignal await) {
                names.add(await.name());
            }
        }
        return Set.copyOf(names);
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

    private static Map<String, Fragment> fragments(RemoteProto.ScenarioDefinition definition, boolean holds) {
        Map<String, Fragment> fragments = new java.util.LinkedHashMap<>();
        // A fragment's own steps may not invoke one (no recursion) and are decoded as written: ${...} stays text until an invocation.
        Decoder inside = new Decoder(definition.getExternalWorkload(), holds, Map.of(), text -> text);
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
                case WAIT_FOR:
                    if (!externalWorkload) {
                        throw invalid(label + " waits for traffic and the run has no external workload to produce it");
                    }
                    if (!wire.getWaitFor().hasSelector()) {
                        throw invalid(label + " must state its selector");
                    }
                    return List.of(new Step.WaitFor(RemoteFaults.selectorToDomain(wire.getWaitFor().getSelector())));
                case ARM:
                    if (!wire.getArm().hasRule()) {
                        throw invalid(label + " must state its rule");
                    }
                    return List.of(new Step.Inject(RemoteFaults.toDomain(wire.getArm().getRule(), holds)));
                case RELEASE_HOLD:
                    if (wire.getReleaseHold().getRuleId().isBlank()) {
                        throw invalid(label + " must name the rule whose hold it releases");
                    }
                    return List.of(new Step.ReleaseHold(new RuleId(wire.getReleaseHold().getRuleId())));
                case PARALLEL: {
                    RemoteProto.ParallelStep parallel = wire.getParallel();
                    Step.JoinPolicy policy;
                    switch (parallel.getJoin()) {
                        case JOIN_POLICY_FAIL_FAST:
                            policy = Step.JoinPolicy.FAIL_FAST;
                            break;
                        case JOIN_POLICY_WAIT_ALL:
                            policy = Step.JoinPolicy.WAIT_ALL;
                            break;
                        default:
                            throw invalid(label + " states no join policy");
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
                    if (witness.getPartitionsCount() == 0) {
                        throw invalid(label + " must name at least one partition");
                    }
                    java.util.Set<TopicPartition> partitions = new java.util.HashSet<>();
                    witness.getPartitionsList().forEach(ref -> partitions.add(new TopicPartition(ref.getTopic(), ref.getPartition())));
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
                    return List.of(new Step.Witness(witness.getName(), StateRequest.unordered(new StateQuery.PartitionOffsets(partitions)), timing));
                }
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
                case REQUEST_OBSERVED:
                    RemoteProto.RequestObservedAssertion observed = wire.getRequestObserved();
                    if (!observed.hasAtLeast()) {
                        throw new IllegalArgumentException("at_least must be stated");
                    }
                    return new RequestObservedAssertion(
                            observed.hasApiKey() ? Optional.of(KafkaApiKey.of(observed.getApiKey())) : Optional.empty(), observed.getAtLeast());
                default:
                    throw new IllegalArgumentException("it states no assertion kind");
            }
        } catch (IllegalArgumentException | NullPointerException bad) {
            throw invalid("assertion " + number + ": " + bad.getMessage());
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
     * The wire outcome. An outcome of a kind this mapping does not know is never mapped to anything but an infrastructure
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
            cancelled.assertions().forEach(result -> wire.addAssertions(assertion(result)));
        } else if (outcome instanceof ScenarioOutcome.InfrastructureError error) {
            wire.setDetail(error.detail());
            error.assertions().forEach(result -> wire.addAssertions(assertion(result)));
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
