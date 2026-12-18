// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.api;

import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import studio.goodlabs.kafka.kestrel.application.service.ExternalWorkloadControl;
import studio.goodlabs.kafka.kestrel.application.service.ScenarioValidation;
import studio.goodlabs.kafka.kestrel.application.service.StepScenarioRunner;
import studio.goodlabs.kafka.kestrel.application.service.TargetAdmission;
import studio.goodlabs.kafka.kestrel.definition.ScenarioFeatureRequirements;
import java.util.TreeSet;
import studio.goodlabs.kafka.kestrel.definition.DefinitionDigest;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.outcome.UnsupportedStage;
import studio.goodlabs.kafka.kestrel.domain.scenario.ElapsedIntervals;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorReportContract;
import studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.ScenarioRequirements;

/**
 * The one admission of an {@link ExecutionRequest}: the canonical checks that {@link Kestrel.ScenarioAccess#preflight} reports and
 * every start repeats on its run's thread. It is pure: no backend is launched, no cluster opened, no client created.
 */
final class RequestAdmission {
    private RequestAdmission() {}

    /** The first refusal found, the part it belongs to and the parts established before it. */
    private record Refusal(Preflight.Part part, String code, ScenarioOutcome outcome, Set<Preflight.Part> passed) {}

    /** The static question of a target, asked of the actual backend registry. */
    @FunctionalInterface
    interface TargetProbe {
        /** @throws TargetRefused the registry refuses the backend name or its options */
        TargetAdmission.Result ask(ExecutionTarget target, Scenario bound);
    }

    /** The registry refused the backend name or options of a target: {@code Invalid}, nothing ran. */
    static final class TargetRefused extends RuntimeException {
        private static final long serialVersionUID = 1L;
        private final String code;
        private final transient ScenarioOutcome outcome;
        TargetRefused(String code, ScenarioOutcome outcome, IllegalArgumentException cause) {
            super(((ScenarioOutcome.Invalid) outcome).detail(), cause);
            this.code = code;
            this.outcome = outcome;
        }
        String code() { return code; }
        ScenarioOutcome outcome() { return outcome; }
    }

    /** What a registry's refusal of a backend name or its options is, whether a preflight reports it or a start ends with it. */
    static TargetRefused backendRefusal(String backend, Set<String> registered, IllegalArgumentException refused) {
        var outcome = new ScenarioOutcome.Invalid("the backend refused the definition: " + refused.getMessage());
        return new TargetRefused(registered.contains(backend) ? "target.backend-refused" : "target.backend-unknown", outcome, refused);
    }

    /**
     * Judges the request. {@code executor} is the resolved executor of a managed or operations binding, absent for every
     * other binding; an unknown managed reference never reaches here ({@link #unknownExecutor}). At {@link Preflight.Depth#TARGET}
     * a request not refused before its target is also put to {@code probe}.
     */
    static Preflight judge(ExecutionRequest request, Optional<OperationBinding> executor, Preflight.Depth depth, TargetProbe probe) {
        return assemble(request, find(request, executor), depth, probe);
    }

    /** The request names a managed executor nothing registered: a start throws, so no run has an outcome to report. */
    static Preflight unknownExecutor(ExecutionRequest request, ActorExecutorProvider.Reference reference, Preflight.Depth depth) {
        var message = "unknown managed executor " + reference.id() + "@" + reference.revision();
        return new Preflight(depth, Preflight.Status.REFUSED,
                new Preflight.Check(Preflight.Part.DEFINITION, Preflight.Status.UNDETERMINABLE, List.of(notEvaluated())),
                new Preflight.Check(Preflight.Part.BINDING, Preflight.Status.REFUSED,
                        List.of(new Preflight.Diagnostic(Preflight.Severity.ERROR, "executor.unknown", message, Set.of()))),
                new Preflight.Check(Preflight.Part.EXECUTOR, Preflight.Status.UNDETERMINABLE, List.of(notEvaluated())),
                new Preflight.Check(Preflight.Part.TARGET, Preflight.Status.UNDETERMINABLE, List.of(notEvaluated())),
                Optional.empty(), Set.of(), digest(request), Optional.empty());
    }

    private static Preflight.Diagnostic notEvaluated() {
        return new Preflight.Diagnostic(Preflight.Severity.NOTICE, "not-evaluated", "an earlier part of the request is refused", Set.of());
    }

    /** What asking the target came to: a refusal, a question that could not be answered, or no known refusal. */
    private record Asked(Optional<Refusal> refusal, Optional<String> undeterminable) {}

    private static Asked askTarget(ExecutionRequest request, TargetProbe probe) {
        var passed = Set.of(Preflight.Part.DEFINITION, Preflight.Part.BINDING, Preflight.Part.EXECUTOR);
        final TargetAdmission.Result result;
        try { result = probe.ask(request.target(), boundScenario(request)); }
        catch (TargetRefused refused) { return new Asked(Optional.of(new Refusal(Preflight.Part.TARGET, refused.code(), refused.outcome(), passed)), Optional.empty()); }
        if (result.refusal().isPresent()) {
            var outcome = result.refusal().get();
            var code = outcome instanceof ScenarioOutcome.Inapplicable ? "target.kafka-inapplicable"
                    : outcome instanceof ScenarioOutcome.Invalid ? "target.variant-ambiguous"
                    : outcome instanceof ScenarioOutcome.Unsupported unsupported && unsupported.missing().contains(CoreCapabilities.CONTROLLER_ENDPOINT) ? "target.controller-endpoint-unavailable"
                    : outcome instanceof ScenarioOutcome.Unsupported unsupported && !unsupported.missing().isEmpty() ? "target.capability-missing"
                    : "target.unsupported";
            return new Asked(Optional.of(new Refusal(Preflight.Part.TARGET, code, outcome, passed)), Optional.empty());
        }
        return new Asked(Optional.empty(), result.undeterminable());
    }

    /** The scenario a start would hand the backend: the definition's, bound to the target's cluster settings. */
    private static Scenario boundScenario(ExecutionRequest request) {
        if (request instanceof ExecutionRequest.Hosted<?> hosted && hosted.definition() instanceof DefinitionSource.Portable portable
                && (hosted.binding() instanceof HostedBinding.Managed || hosted.binding() instanceof HostedBinding.Operations))
            return ManagedActorExecution.bindTarget(portable.definition(), request.target());
        Scenario scenario = request.definition() instanceof DefinitionSource.Portable portable ? portable.definition().scenario()
                : ((DefinitionSource.Native<?>) request.definition()).definition().scenario();
        return scenario.withCluster(request.target().bind(scenario.cluster()));
    }

    private static Preflight assemble(ExecutionRequest request, Optional<Refusal> structural, Preflight.Depth depth, TargetProbe probe) {
        Optional<Refusal> found = structural;
        Optional<String> unreachable = Optional.empty();
        boolean asked = false;
        if (found.isEmpty() && depth == Preflight.Depth.TARGET) {
            var answer = askTarget(request, probe);
            found = answer.refusal();
            unreachable = answer.undeterminable();
            asked = true;
        }
        var checks = new Preflight.Check[Preflight.Part.values().length];
        boolean negotiated = found.isEmpty() && !asked && needsNegotiation(request);
        for (var part : Preflight.Part.values()) {
            Preflight.Check check;
            if (found.isPresent() && found.get().part() == part)
                check = new Preflight.Check(part, Preflight.Status.REFUSED, List.of(diagnostic(found.get())));
            else if (found.isPresent() && !found.get().passed().contains(part))
                check = new Preflight.Check(part, Preflight.Status.UNDETERMINABLE, List.of(notEvaluated()));
            else if (!asked && part == Preflight.Part.TARGET)
                check = new Preflight.Check(part, Preflight.Status.UNDETERMINABLE, List.of(negotiated
                        ? new Preflight.Diagnostic(Preflight.Severity.NOTICE, "target.negotiated",
                                "the definition's compatibility requirements are decided on the negotiated target, which a structural preflight does not open", Set.of())
                        : new Preflight.Diagnostic(Preflight.Severity.NOTICE, "target.not-asked",
                                "a structural preflight does not ask the backend registry or the backend's static answer, so target support is not established", Set.of())));
            else if (asked && part == Preflight.Part.TARGET && unreachable.isPresent())
                check = new Preflight.Check(part, Preflight.Status.UNDETERMINABLE, List.of(new Preflight.Diagnostic(
                        Preflight.Severity.NOTICE, "target.unanswered",
                        "the backend could not be asked, so its support is not established (" + unreachable.get() + "); a start meets the same failure with its own cause", Set.of())));
            else if (asked && part == Preflight.Part.TARGET)
                check = new Preflight.Check(part, Preflight.Status.ESTABLISHED, List.of(new Preflight.Diagnostic(
                        Preflight.Severity.NOTICE, "target.static-only",
                        "the registered backend's static answer only: a started session's runtime capabilities and effective compatibility are checked when a run starts, and this is not qualification", Set.of())));
            else check = Preflight.Check.established(part);
            checks[part.ordinal()] = check;
        }
        var all = List.of(checks);
        var status = all.stream().anyMatch(c -> c.status() == Preflight.Status.REFUSED) ? Preflight.Status.REFUSED
                : all.stream().anyMatch(c -> c.status() == Preflight.Status.UNDETERMINABLE) ? Preflight.Status.UNDETERMINABLE
                : Preflight.Status.ESTABLISHED;
        Optional<ScenarioRequirements> requirements = Optional.empty();
        Set<String> features = Set.of();
        if (found.isEmpty() || found.get().part() != Preflight.Part.DEFINITION) {
            if (request.definition() instanceof DefinitionSource.Portable portable) {
                try {
                    requirements = Optional.of(ScenarioValidation.inspect(portable.definition()));
                    features = remoteFeatures(request, portable.definition());
                } catch (IllegalArgumentException invalid) { /* the definition is refused: it has no requirements to report */ }
            }
        }
        return new Preflight(depth, status, checks[0], checks[1], checks[2], checks[3], requirements, features, digest(request),
                found.map(Refusal::outcome));
    }

    /** The features a remote host must offer to run the request: what its definition needs and what its lane needs. Native workloads and
     * a consumer-supplied operations binding have no remote form. */
    private static Set<String> remoteFeatures(ExecutionRequest request, PortableScenario definition) {
        var features = new TreeSet<>(ScenarioFeatureRequirements.of(definition));
        if (request instanceof ExecutionRequest.Hosted<?> hosted && hosted.binding() instanceof HostedBinding.Managed)
            features.add(ScenarioFeatureRequirements.MANAGED_EXECUTION);
        if (request instanceof ExecutionRequest.External external && external.binding().actors().isPresent())
            features.add(ScenarioFeatureRequirements.ACTOR_REPORT);
        return features;
    }

    private static Preflight.Diagnostic diagnostic(Refusal refusal) {
        var outcome = refusal.outcome();
        if (outcome instanceof ScenarioOutcome.Invalid invalid)
            return new Preflight.Diagnostic(Preflight.Severity.ERROR, refusal.code(), invalid.detail(), Set.of());
        if (outcome instanceof ScenarioOutcome.Unsupported unsupported)
            return new Preflight.Diagnostic(Preflight.Severity.ERROR, refusal.code(), unsupported.detail(), unsupported.missing());
        return new Preflight.Diagnostic(Preflight.Severity.ERROR, refusal.code(), outcome.toString(), Set.of());
    }

    /** A broker requirement, a variant's applicability or a runtime premise is decided on the negotiated broker, which a request judged without opening anything cannot know. */
    private static boolean needsNegotiation(ExecutionRequest request) {
        Scenario scenario = request.definition() instanceof DefinitionSource.Portable portable ? portable.definition().scenario()
                : ((DefinitionSource.Native<?>) request.definition()).definition().scenario();
        return !scenario.compatibility().requirements().broker().isEmpty() || !scenario.compatibility().exactWire().isEmpty()
                || scenario.variants().stream().anyMatch(variant -> !variant.applicability().isEmpty() || !variant.premises().isEmpty());
    }

    private static Optional<String> digest(ExecutionRequest request) {
        if (!(request.definition() instanceof DefinitionSource.Portable portable)) return Optional.empty();
        try {
            return portable.origin().isPresent() ? DefinitionDigest.of(portable.origin().orElseThrow()) : DefinitionDigest.of(portable.definition());
        } catch (IllegalArgumentException notEncodable) {
            return Optional.empty();
        }
    }

    /** The terminal outcome a start of the request ends with, empty when no refusal is known. */
    static Optional<ScenarioOutcome> refusal(ExecutionRequest request, Optional<OperationBinding> executor) {
        return find(request, executor).map(Refusal::outcome);
    }

    private static Optional<Refusal> find(ExecutionRequest request, Optional<OperationBinding> executor) {
        if (request instanceof ExecutionRequest.External external) return external(external);
        var hosted = (ExecutionRequest.Hosted<?>) request;
        if (hosted.definition() instanceof DefinitionSource.Native<?> nativeDefinition) return nativeDefinition(hosted, nativeDefinition);
        var source = (DefinitionSource.Portable) hosted.definition();
        var portable = source.definition();
        var binding = hosted.binding();
        if (binding instanceof HostedBinding.None) return unbound(hosted, portable);
        if (binding instanceof HostedBinding.NativeWorkload<?>)
            return Optional.of(new Refusal(Preflight.Part.BINDING, "binding.native-workload",
                    new ScenarioOutcome.Invalid("a native workload requires a native definition, not a portable one"), Set.of(Preflight.Part.DEFINITION)));
        return managed(hosted, portable, executor);
    }

    private static Optional<Refusal> managed(ExecutionRequest.Hosted<?> hosted, PortableScenario definition, Optional<OperationBinding> executor) {
        var hosting = hosted.binding() instanceof HostedBinding.Operations operations
                ? new ManagedActorExecution.Hosting(true, operations.interventions()) : ManagedActorExecution.Hosting.MANAGED;
        return ManagedActorExecution.refusal(definition, hosted.target(), executor.orElseThrow(), hosting)
                .map(found -> new Refusal(found.part(), found.code(), found.outcome(), found.passed()));
    }

    private static Optional<Refusal> unbound(ExecutionRequest.Hosted<?> hosted, PortableScenario definition) {
        var invalid = ScenarioValidation.validate(definition);
        if (invalid.isPresent()) return Optional.of(new Refusal(Preflight.Part.DEFINITION, "definition.invalid", invalid.orElseThrow(), Set.of()));
        if (definition.hasWorkload())
            return Optional.of(new Refusal(Preflight.Part.BINDING, "binding.workload-required",
                    new ScenarioOutcome.Invalid("the definition declares a workload, so it needs a managed executor, an operations binding or the external lane"),
                    Set.of(Preflight.Part.DEFINITION)));
        var whole = ScenarioValidation.validate(definition.scenario(), StepScenarioRunner.withoutWorkload());
        if (whole.isPresent()) return Optional.of(new Refusal(Preflight.Part.DEFINITION, "definition.invalid", whole.orElseThrow(), Set.of()));
        return targetRefusal(definition.scenario(), hosted.target(), Set.of(Preflight.Part.DEFINITION, Preflight.Part.BINDING, Preflight.Part.EXECUTOR));
    }

    private static Optional<Refusal> nativeDefinition(ExecutionRequest.Hosted<?> hosted, DefinitionSource.Native<?> source) {
        if (!(hosted.binding() instanceof HostedBinding.NativeWorkload<?> workload))
            return Optional.of(new Refusal(Preflight.Part.BINDING, "binding.native-workload-required",
                    new ScenarioOutcome.Invalid("a native definition requires a native workload"), Set.of(Preflight.Part.DEFINITION)));
        return nativeRefusal(source.definition(), workload.workload(), hosted.target());
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static Optional<Refusal> nativeRefusal(NativeDefinition definition, Workload workload, ExecutionTarget target) {
        var driver = Kestrel.driver(definition, workload, new AtomicReference<WorkloadObservations>());
        final Scenario bound;
        try { bound = definition.scenario().withCluster(target.bind(definition.scenario().cluster())); }
        catch (IllegalArgumentException malformed) {
            return Optional.of(new Refusal(Preflight.Part.TARGET, "target.invalid", new ScenarioOutcome.Invalid(malformed.getMessage()),
                    Set.of(Preflight.Part.DEFINITION, Preflight.Part.BINDING, Preflight.Part.EXECUTOR)));
        }
        var whole = ScenarioValidation.validate(bound, StepScenarioRunner.withWorkload(driver));
        if (whole.isPresent()) return Optional.of(new Refusal(Preflight.Part.DEFINITION, "definition.invalid", whole.orElseThrow(), Set.of()));
        var targetInvalid = ScenarioValidation.validateTarget(bound);
        return targetInvalid.map(outcome -> new Refusal(Preflight.Part.TARGET, "target.invalid", outcome,
                Set.of(Preflight.Part.DEFINITION, Preflight.Part.BINDING, Preflight.Part.EXECUTOR)));
    }

    private static Optional<Refusal> targetRefusal(Scenario scenario, ExecutionTarget target, Set<Preflight.Part> passed) {
        final Scenario bound;
        try { bound = scenario.withCluster(target.bind(scenario.cluster())); }
        catch (IllegalArgumentException malformed) {
            return Optional.of(new Refusal(Preflight.Part.TARGET, "target.invalid", new ScenarioOutcome.Invalid(malformed.getMessage()), passed));
        }
        return ScenarioValidation.validateTarget(bound).map(outcome -> new Refusal(Preflight.Part.TARGET, "target.invalid", outcome, passed));
    }

    /**
     * The actual Java external binding against the definition: it must match whether the definition declares an actor plan, its
     * intervention choices must be well formed, and the Java receipt vocabulary must cover the plan (otherwise {@code Unsupported}
     * at {@code PREFLIGHT}). It opens no client and no backend.
     */
    private static Optional<Refusal> external(ExecutionRequest.External request) {
        var definition = request.definition().definition();
        var binding = request.binding();
        var invalid = ScenarioValidation.validate(definition);
        if (invalid.isPresent()) return Optional.of(new Refusal(Preflight.Part.DEFINITION, "definition.invalid", invalid.orElseThrow(), Set.of()));
        if (!definition.hasWorkload() || definition.actorPlan().isPresent() != binding.actors().isPresent())
            return Optional.of(new Refusal(Preflight.Part.BINDING, "binding.mismatch",
                    new ScenarioOutcome.Invalid("external workload and actor binding must match the portable definition"), Set.of(Preflight.Part.DEFINITION)));
        if (definition.actorPlan().isPresent()) {
            var plan = definition.actorPlan().orElseThrow();
            try { binding.actors().orElseThrow().validate(plan.interventionCheckpoints()); }
            catch (IllegalArgumentException malformed) {
                return Optional.of(new Refusal(Preflight.Part.BINDING, "binding.malformed", new ScenarioOutcome.Invalid(malformed.getMessage()),
                        Set.of(Preflight.Part.DEFINITION)));
            }
            if (!ActorReportContract.supportsJava(plan))
                return Optional.of(new Refusal(Preflight.Part.BINDING, "binding.receipt-vocabulary",
                        new ScenarioOutcome.Unsupported(Set.of(), UnsupportedStage.PREFLIGHT, "Java typed receipt vocabulary does not cover this actor plan"),
                        Set.of(Preflight.Part.DEFINITION)));
        }
        var control = new ExternalWorkloadControl<ExternalRun.Completion>(new Object(), binding.client(), definition.externalBarriers(), ElapsedIntervals.totalMillis(definition.actorPlan()), change -> {});
        var whole = ScenarioValidation.validate(definition.scenario(), StepScenarioRunner.withWorkload(control).withSignals(control));
        if (whole.isPresent()) return Optional.of(new Refusal(Preflight.Part.DEFINITION, "definition.invalid", whole.orElseThrow(),
                Set.of(Preflight.Part.BINDING, Preflight.Part.EXECUTOR)));
        try { definition.bindTarget(request.target().bind(definition.scenario().cluster())); }
        catch (IllegalArgumentException malformed) {
            return Optional.of(new Refusal(Preflight.Part.TARGET, "target.invalid", new ScenarioOutcome.Invalid(malformed.getMessage()),
                    Set.of(Preflight.Part.DEFINITION, Preflight.Part.BINDING, Preflight.Part.EXECUTOR)));
        }
        return Optional.empty();
    }
}
