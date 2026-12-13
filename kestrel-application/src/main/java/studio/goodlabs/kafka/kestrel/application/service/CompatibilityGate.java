// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.service;

import studio.goodlabs.kafka.kestrel.application.port.out.ClusterBackend;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.CompatibilityRegistry;
import studio.goodlabs.kafka.kestrel.application.port.out.CompatibilityResolution;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClusterCompatibility;
import studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityEvaluator;
import studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityRequirements;
import studio.goodlabs.kafka.kestrel.domain.compatibility.RequirementVerdict;
import studio.goodlabs.kafka.kestrel.domain.compatibility.Verdict;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.outcome.UnsupportedStage;
import studio.goodlabs.kafka.kestrel.domain.outcome.VariantSelection;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.ScenarioVariant;
import studio.goodlabs.kafka.kestrel.domain.scenario.VariantSelector;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;

/**
 * The Kafka-compatibility part of negotiation (ADR-0007), kept apart from capability
 * negotiation: it runs first, and the two never share a vocabulary. It also selects the scenario's
 * variant, because capabilities can be derived only for a selected variant.
 *
 * <p>Before provisioning ({@link #negotiate}):
 *
 * <ol>
 *   <li>Evaluate every variant's requirements (the shared ones and its own) against the declared
 *       profile and the workload's declared client profile. A scenario without variants is one
 *       implicit variant. If every variant is established not to apply the scenario is
 *       {@code Inapplicable}; if more than one is established to apply the selection is
 *       {@code Invalid}.
 *   <li>Put what the registry could not settle to the backend, which promises a profile or says it
 *       cannot present the target. A promise must be for the requested target.
 *   <li>Settle the variants again with the promise and select exactly one (never by priority,
 *       never a weaker fallback). What stays unresolved is {@code Unsupported}, because a cluster
 *       is never provisioned to find out. The scenario is handed back resolved to the selected
 *       variant, so everything downstream (capability derivation included) sees only what will run.
 * </ol>
 *
 * <p>After start ({@link #verify}): the session's effective profile must match the promise and
 * still satisfy the requirements. A deviation is an {@code InfrastructureError}, never
 * {@code Unsupported}, so a suite that skips unsupported scenarios cannot hide it.
 */
final class CompatibilityGate {

    /**
     * Either the outcome that ends the run, or the scenario to run (resolved to its selected
     * variant) with the promise to verify after start (absent when nothing was required) and the
     * selected variant with its reasoning (absent when the scenario has none).
     */
    record Negotiation(
            Optional<ScenarioOutcome> outcome,
            Optional<Scenario> scenario,
            Optional<ClusterCompatibility> promised,
            Optional<ScenarioVariant> variant,
            Optional<VariantSelection> selection) {

        static Negotiation stop(ScenarioOutcome outcome) {
            return new Negotiation(
                    Optional.of(outcome), Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty());
        }

        static Negotiation proceed(
                Scenario scenario, ClusterCompatibility promised, ScenarioVariant variant, VariantSelection selection) {
            return new Negotiation(
                    Optional.empty(),
                    Optional.of(scenario),
                    Optional.ofNullable(promised),
                    Optional.ofNullable(variant),
                    Optional.ofNullable(selection));
        }
    }

    /** A variant's requirements (shared and own) with the verdict of each. */
    private record Evaluated(ScenarioVariant variant, List<RequirementVerdict> verdicts) {
        Verdict verdict() {
            Verdict result = Verdict.SATISFIED;
            for (RequirementVerdict v : verdicts) {
                result = result.and(v.verdict());
            }
            return result;
        }

        boolean hasUnresolvedBrokerRequirement() {
            return verdicts.stream()
                    .anyMatch(v -> v.verdict() == Verdict.INDETERMINATE && v.requirement().isBrokerRequirement());
        }

        List<RequirementVerdict> with(Verdict wanted) {
            return verdicts.stream().filter(v -> v.verdict() == wanted).toList();
        }
    }

    /** Stands for the scenario itself when it has no variants. */
    private static final ScenarioVariant IMPLICIT =
            new ScenarioVariant("(scenario)", CompatibilityRequirements.none(), List.of());

    private final CompatibilityRegistry registry;

    CompatibilityGate(CompatibilityRegistry registry) {
        this.registry = registry;
    }

    Negotiation negotiate(ClusterBackend backend, Scenario scenario) {
        if (!scenario.hasVariants() && scenario.compatibility().isEmpty()) {
            return scenario.compatibility().exactWire().isEmpty()
                    ? Negotiation.proceed(scenario, null, null, null)
                    : negotiateExactWire(backend, scenario);
        }
        boolean variants = scenario.hasVariants();
        List<ScenarioVariant> candidates = variants ? scenario.variants() : List.of(IMPLICIT);
        int brokers = scenario.cluster().brokers();
        ClusterCompatibility declared =
                ClusterCompatibility.uniform(brokers, registry.declaredProfile(scenario.cluster().target()));
        Optional<ScenarioOutcome> unsupportedVersion = exactWireRefusal(scenario, declared);
        if (unsupportedVersion.isPresent()) {
            return Negotiation.stop(unsupportedVersion.get());
        }

        // Stage 1: static evaluation of every variant. The variant's verdict is over all of its requirements.
        List<Evaluated> statics = new ArrayList<>();
        for (ScenarioVariant candidate : candidates) {
            List<CompatibilityRequirement> requirements =
                    variants ? scenario.requirementsOf(candidate).all() : scenario.compatibility().requirements().all();
            List<RequirementVerdict> verdicts = new ArrayList<>();
            for (CompatibilityRequirement requirement : requirements) {
                verdicts.add(CompatibilityEvaluator.evaluate(requirement, declared, scenario.compatibility().client()));
            }
            statics.add(new Evaluated(candidate, verdicts));
        }
        VariantSelector.Selection first = VariantSelector.select(candidatesOf(statics));
        if (first instanceof VariantSelector.Selection.NoneApplies) {
            List<RequirementVerdict> evidence = new ArrayList<>();
            List<String> reasons = new ArrayList<>();
            for (Evaluated e : statics) {
                evidence.addAll(e.with(Verdict.UNSATISFIED));
                reasons.add(e.variant().name() + " " + e.with(Verdict.UNSATISFIED));
            }
            return Negotiation.stop(new ScenarioOutcome.Inapplicable(
                    "this Kafka target cannot satisfy the scenario's compatibility requirements: "
                            + (variants ? "no variant applies: " + reasons : evidence),
                    evidence));
        }
        if (first instanceof VariantSelector.Selection.Ambiguous ambiguous) {
            return Negotiation.stop(ambiguous(ambiguous));
        }
        List<Evaluated> live = statics.stream().filter(e -> e.verdict() != Verdict.UNSATISFIED).toList();
        // Only broker facts can be settled by the backend; whether the client selects a mode only the workload can say.
        if (first instanceof VariantSelector.Selection.Unresolved
                && live.stream().noneMatch(Evaluated::hasUnresolvedBrokerRequirement)) {
            return Negotiation.stop(unresolved(
                    variants ? "variant selection could not be established" : "client compatibility could not be established",
                    live.stream().flatMap(e -> e.with(Verdict.INDETERMINATE).stream()).toList()));
        }

        // Stage 2: the backend promises a profile. It is asked only about the variants still possible.
        Set<CompatibilityRequirement> asked = new HashSet<>();
        for (Evaluated e : live) {
            e.verdicts().stream()
                    .map(RequirementVerdict::requirement)
                    .filter(CompatibilityRequirement::isBrokerRequirement)
                    .forEach(asked::add);
        }
        CompatibilityResolution resolution = backend.resolveCompatibility(scenario.cluster(), asked);
        if (resolution instanceof CompatibilityResolution.Unsupported unsupported) {
            return Negotiation.stop(new ScenarioOutcome.Unsupported(
                    Set.of(), UnsupportedStage.PREFLIGHT, "backend cannot present the Kafka target: " + unsupported.reason()));
        }
        ClusterCompatibility promised = ((CompatibilityResolution.Presents) resolution).promised();

        // The promise must be about the cluster that was asked for, whatever the requirements say.
        List<String> mismatches = targetMismatches(scenario, promised);
        if (!mismatches.isEmpty()) {
            return Negotiation.stop(new ScenarioOutcome.Unsupported(
                    Set.of(), UnsupportedStage.PREFLIGHT,
                    "backend promised a cluster other than the requested Kafka target: " + mismatches));
        }

        Optional<ScenarioOutcome> versionRefusedByPromise = exactWireRefusal(scenario, promised);
        if (versionRefusedByPromise.isPresent()) {
            return Negotiation.stop(versionRefusedByPromise.get());
        }

        // Stage 3: settle again with the promise, then select exactly one. A statically settled fact stays
        // settled; an unresolved one takes the backend's promise; a promise that contradicts a requirement
        // leaves that variant unsatisfied.
        List<Evaluated> settled = new ArrayList<>();
        for (Evaluated e : statics) {
            settled.add(e.verdict() == Verdict.UNSATISFIED ? e : withPromise(e, promised, scenario));
        }
        VariantSelector.Selection chosen = VariantSelector.select(candidatesOf(settled));
        if (chosen instanceof VariantSelector.Selection.Ambiguous ambiguous) {
            return Negotiation.stop(ambiguous(ambiguous));
        }
        if (!(chosen instanceof VariantSelector.Selection.Selected selected)) {
            List<RequirementVerdict> unmet = new ArrayList<>();
            for (Evaluated e : settled) {
                if (e.verdict() != Verdict.SATISFIED) {
                    unmet.addAll(e.with(Verdict.UNSATISFIED));
                    unmet.addAll(e.with(Verdict.INDETERMINATE));
                }
            }
            if (!variants) {
                return Negotiation.stop(unresolved("backend's promised profile does not meet the requirements", unmet));
            }
            return Negotiation.stop(unresolved(
                    chosen instanceof VariantSelector.Selection.Unresolved
                            ? "variant selection is unresolved after backend compatibility resolution"
                            : "no variant can be selected on the backend's promised profile",
                    unmet));
        }
        ScenarioVariant variant = selected.variant();
        if (!variants) {
            return Negotiation.proceed(scenario, promised, null, null);
        }
        Evaluated chosenOne = settled.stream().filter(e -> e.variant().equals(variant)).findFirst().orElseThrow();
        return Negotiation.proceed(
                scenario.resolve(variant), promised, variant, new VariantSelection(variant.name(), chosenOne.verdicts()));
    }

    /**
     * A plan that authors no requirement but exchanges exact-wire versions (#525, S20): each version is judged against the profile the
     * registry declares and then the one the backend promises, wherever the target states the API. Nothing authored is at stake, so a
     * target that states no range, or a backend that cannot present the target, does not refuse the plan on a guess; the started
     * session's effective profile decides then ({@link #verifyExactWire}). It is never a promise the run is held to afterwards.
     */
    private Negotiation negotiateExactWire(ClusterBackend backend, Scenario scenario) {
        ClusterCompatibility declared = ClusterCompatibility.uniform(
                scenario.cluster().brokers(), registry.declaredProfile(scenario.cluster().target()));
        Optional<ScenarioOutcome> refused = exactWireRefusal(scenario, declared);
        if (refused.isEmpty()) {
            CompatibilityResolution resolution = backend.resolveCompatibility(
                    scenario.cluster(), Set.copyOf(scenario.compatibility().exactWire()));
            if (resolution instanceof CompatibilityResolution.Presents presents) {
                refused = exactWireRefusal(scenario, presents.promised());
            }
        }
        return refused.isPresent() ? Negotiation.stop(refused.get()) : Negotiation.proceed(scenario, null, null, null);
    }

    /** {@code Inapplicable} when the profile states that it does not support a version the plan exchanges; what it does not state is left to the session. */
    private static Optional<ScenarioOutcome> exactWireRefusal(Scenario scenario, ClusterCompatibility profile) {
        List<RequirementVerdict> unmet = new ArrayList<>();
        for (CompatibilityRequirement.ApiVersions version : scenario.compatibility().exactWire()) {
            RequirementVerdict verdict = CompatibilityEvaluator.evaluate(version, profile, scenario.compatibility().client());
            if (verdict.verdict() == Verdict.UNSATISFIED) {
                unmet.add(verdict);
            }
        }
        if (unmet.isEmpty()) {
            return Optional.empty();
        }
        return Optional.of(new ScenarioOutcome.Inapplicable(
                "this Kafka target does not support the protocol versions the plan exchanges, and no other version is substituted: " + unmet, unmet));
    }

    /**
     * After start, for what the target did not state before it ran: a version the plan exchanges that the session's effective profile
     * states it does not support is {@code Unsupported} at {@code RUNTIME}, before the workload runs. A session that states no profile,
     * or no range for the API, leaves the version to the exchange itself, which fails explicitly if the broker refuses it.
     */
    Optional<ScenarioOutcome> verifyExactWire(Scenario scenario, ClusterSession session) {
        if (scenario.compatibility().exactWire().isEmpty()) {
            return Optional.empty();
        }
        Optional<ClusterCompatibility> effective = session.effectiveCompatibility();
        if (effective.isEmpty()) {
            return Optional.empty();
        }
        Optional<ScenarioOutcome> refused = exactWireRefusal(scenario, effective.get());
        return refused.map(outcome -> new ScenarioOutcome.Unsupported(
                Set.of(), UnsupportedStage.RUNTIME, ((ScenarioOutcome.Inapplicable) outcome).detail()));
    }

    private static List<VariantSelector.Candidate> candidatesOf(List<Evaluated> evaluated) {
        return evaluated.stream().map(e -> new VariantSelector.Candidate(e.variant(), e.verdict())).toList();
    }

    private static Evaluated withPromise(Evaluated e, ClusterCompatibility promised, Scenario scenario) {
        List<RequirementVerdict> combined = new ArrayList<>();
        for (RequirementVerdict settled : e.verdicts()) {
            if (!settled.requirement().isBrokerRequirement()) {
                combined.add(settled);
                continue;
            }
            RequirementVerdict fromPromise =
                    CompatibilityEvaluator.evaluate(settled.requirement(), promised, scenario.compatibility().client());
            Verdict verdict = settled.verdict() == Verdict.INDETERMINATE
                    ? fromPromise.verdict()
                    : (fromPromise.verdict() == Verdict.UNSATISFIED ? Verdict.UNSATISFIED : settled.verdict());
            combined.add(new RequirementVerdict(
                    settled.requirement(), verdict, verdict == settled.verdict() ? settled.reason() : fromPromise.reason()));
        }
        return new Evaluated(e.variant(), combined);
    }

    private static ScenarioOutcome ambiguous(VariantSelector.Selection.Ambiguous ambiguous) {
        List<String> names = ambiguous.satisfied().stream().map(ScenarioVariant::name).toList();
        return new ScenarioOutcome.Invalid("ambiguous variant selection: " + names
                + " all apply to this Kafka target; variants must be mutually exclusive, and none is chosen by order");
    }

    private static List<String> targetMismatches(Scenario scenario, ClusterCompatibility promised) {
        List<String> mismatches = new ArrayList<>();
        int expected = scenario.cluster().brokers();
        if (promised.brokers().size() != expected) {
            mismatches.add("requested " + expected + " brokers but promised " + promised.brokers().size());
        }
        // The target fixes a count and a release, not broker identities, so ids are not constrained here.
        promised.brokers().forEach((id, profile) -> {
            if (!profile.release().equals(scenario.cluster().target().release())) {
                mismatches.add(id + " is promised at release " + profile.release() + " but "
                        + scenario.cluster().target().release() + " was requested");
            }
        });
        return mismatches;
    }

    /**
     * After start: the effective profile must match the promise and still satisfy the requirements.
     * {@code scenario} is the one that runs, already resolved to its selected variant.
     */
    Optional<ScenarioOutcome> verify(Scenario scenario, ClusterSession session, ClusterCompatibility promised) {
        Optional<ClusterCompatibility> effective = session.effectiveCompatibility();
        if (effective.isEmpty()) {
            return Optional.of(new ScenarioOutcome.InfrastructureError(
                    "the backend promised a compatibility profile but the session reports none"));
        }
        List<String> deviations = effective.get().deviationsFrom(promised);
        if (!deviations.isEmpty()) {
            return Optional.of(new ScenarioOutcome.InfrastructureError(
                    "the session deviates from the compatibility the backend promised: " + deviations));
        }
        List<RequirementVerdict> unmet = new ArrayList<>();
        for (CompatibilityRequirement requirement : scenario.compatibility().requirements().broker()) {
            RequirementVerdict verdict =
                    CompatibilityEvaluator.evaluate(requirement, effective.get(), scenario.compatibility().client());
            if (verdict.verdict() != Verdict.SATISFIED) {
                unmet.add(verdict);
            }
        }
        if (!unmet.isEmpty()) {
            return Optional.of(new ScenarioOutcome.InfrastructureError(
                    "the session's effective compatibility does not satisfy the requirements that were negotiated: " + unmet));
        }
        return Optional.empty();
    }

    private static ScenarioOutcome unresolved(String what, List<RequirementVerdict> verdicts) {
        return new ScenarioOutcome.Unsupported(Set.of(), UnsupportedStage.PREFLIGHT, what + ": " + verdicts);
    }
}
