// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.service;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import studio.goodlabs.kafka.kestrel.domain.assertion.ApplicationAssertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.Assertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.EvidenceAssertion;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProfile;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.ScenarioRequirements;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;
import studio.goodlabs.kafka.kestrel.domain.scenario.Steps;

/** Pure admission checks shared by Java, the remote host and the actual execution engine. */
public final class ScenarioValidation {
    private ScenarioValidation() {}

    /** Validate every variant, before selection or backend creation. */
    public static Optional<ScenarioOutcome> validate(Scenario scenario, ScenarioRunner runner) {
        return whole(scenario, runner::validate);
    }

    /** Validate the declared portable contract, not a consumer's actual implementation or backend support. */
    public static Optional<ScenarioOutcome> validate(PortableScenario definition) {
        var wrongKind = witnessOfAnotherKind(definition.scenario());
        if (wrongKind.isPresent()) return invalid(wrongKind.get());
        return whole(definition.scenario(), scenario -> resolved(scenario, definition.hasWorkload(),
                definition.hasWorkload(), definition.hasWorkload(), scenario.compatibility().client()));
    }

    /**
     * A reference to a witness has a kind: an assertion that reads a witness as a log is not satisfied by a step that takes it as
     * partition offsets. The check is by name and kind, in every branch, and is the validator's answer to a wrong-kind reference that
     * the typed {@code WitnessRef} makes a compile error in Java. A witness taken by another kind of step is not judged here.
     */
    private static Optional<String> witnessOfAnotherKind(Scenario scenario) {
        var taken = new ArrayList<Step.Witness>();
        var steps = new ArrayList<>(scenario.steps());
        scenario.variants().forEach(variant -> steps.addAll(variant.steps()));
        for (var step : Steps.flatten(steps)) if (step instanceof Step.Witness witness) taken.add(witness);
        for (var assertion : scenario.assertions()) {
            if (!(assertion instanceof studio.goodlabs.kafka.kestrel.domain.assertion.EvidenceAssertion evidence)) continue;
            for (var need : evidence.witnesses()) {
                for (var witness : taken) {
                    if (witness.name().equals(need.name()) && !witness.request().query().kind().equals(need.kind()))
                        return Optional.of("assertion '" + assertion.name() + "' reads witness '" + need.name() + "' as " + need.kind()
                                + ", but the step that takes it asks for " + witness.request().query().kind());
                }
            }
        }
        return Optional.empty();
    }

    /** Check prerequisites that depend on the actual execution target, not the portable definition. */
    public static Optional<ScenarioOutcome> validateTarget(Scenario bound) {
        try {
            PortableScenario.validateTarget(bound, bound.cluster());
            return Optional.empty();
        } catch (IllegalArgumentException bad) {
            return invalid(bad.getMessage());
        }
    }

    /**
     * Shared pure inspection: the capability requirements of a validated definition, the union and one set per variant
     * (shared requirements included) in declaration order. No variant is selected and nothing is provisioned, so the union
     * is informational; only the selected variant's requirements are demanded at execution. A definition that fails
     * {@link #validate(PortableScenario)} is refused with {@link IllegalArgumentException}.
     */
    public static ScenarioRequirements inspect(PortableScenario definition) {
        Objects.requireNonNull(definition, "definition");
        var invalid = validate(definition);
        if (invalid.isPresent()) {
            throw new IllegalArgumentException(invalid.get() instanceof ScenarioOutcome.Invalid detail ? detail.detail() : invalid.get().toString());
        }
        var scenario = definition.scenario();
        if (!scenario.hasVariants()) return new ScenarioRequirements(scenario.requiredCapabilities(), List.of());
        Set<CapabilityRequirement> union = new LinkedHashSet<>();
        List<ScenarioRequirements.Variant> variants = new ArrayList<>();
        for (var variant : scenario.variants()) {
            var requirements = scenario.resolve(variant).requiredCapabilities();
            union.addAll(requirements);
            variants.add(new ScenarioRequirements.Variant(variant.name(), requirements));
        }
        return new ScenarioRequirements(union, variants);
    }

    private static Optional<ScenarioOutcome> whole(Scenario scenario,
            java.util.function.Function<Scenario, Optional<ScenarioOutcome>> check) {
        if (scenario.isResolved()) {
            return invalid("scenario " + scenario.name() + " is already resolved to a variant ("
                    + scenario.resolvedFrom().orElseThrow() + "); submit the scenario with all its variants, so that exactly one is selected");
        }
        if (!scenario.hasVariants()) return check.apply(scenario);
        for (var variant : scenario.variants()) {
            var invalid = check.apply(scenario.resolve(variant));
            if (invalid.isPresent() && invalid.get() instanceof ScenarioOutcome.Invalid detail) {
                return invalid("variant '" + variant.name() + "': " + detail.detail());
            }
        }
        return Optional.empty();
    }

    static Optional<ScenarioOutcome> resolved(Scenario scenario, boolean hasWorkload,
            boolean cooperative, boolean hasSignals, ClientProfile client) {
        Objects.requireNonNull(scenario, "scenario");
        if (scenario.hasVariants()) {
            return invalid("scenario " + scenario.name() + " still has variants; the runner runs the selected one");
        }
        if (scenario.assertions().isEmpty()) {
            return invalid("scenario " + scenario.name() + " has no assertions: a run that asserts nothing "
                    + "proves nothing, so it cannot pass");
        }
        java.util.Set<String> witnessNames = new java.util.HashSet<>();
        for (Step step : Steps.flatten(scenario.steps())) {
            if (step instanceof Step.AwaitPartitionProgress progress && !witnessNames.add(progress.name())) return invalid("duplicate partition progress witness " + progress.name());
            if (step instanceof Step.AwaitConnectionRejection rejection && !witnessNames.add(rejection.name())) return invalid("duplicate connection rejection witness " + rejection.name());
            if (step instanceof Step.AwaitGroupEmpty empty && !witnessNames.add(empty.name())) return invalid("duplicate empty group witness " + empty.name());
            if (step instanceof Step.AwaitTransactionExpiry expiry && !witnessNames.add(expiry.name())) return invalid("duplicate transaction expiry witness " + expiry.name());
            if (step instanceof Step.Witness witness && !witnessNames.add(witness.name())) {
                return invalid("witness " + witness.name() + " is taken twice: the later record would hide the "
                        + "earlier one, so an assertion could not say which state it read");
            }
        }
        Optional<String> composition = Steps.problem(scenario.steps());
        if (composition.isPresent()) {
            return invalid("scenario " + scenario.name() + ": " + composition.get());
        }
        Optional<String> lifecycle = Steps.workloadProblem(scenario.steps(), hasWorkload);
        if (lifecycle.isPresent()) return invalid(lifecycle.get());
        if (!Steps.workloadCheckpoints(scenario.steps()).isEmpty() && !cooperative) {
            return invalid("workload checkpoints require a cooperative workload driver");
        }
        if (!hasSignals) {
            for (Step step : Steps.flatten(scenario.steps())) {
                if (step instanceof Step.AwaitSignal await) {
                    return invalid("step AwaitSignal " + await.name() + " waits for an external signal and the run has no source "
                            + "of signals, so it could never be satisfied");
                }
            }
        }
        if (!hasWorkload) {
            for (Assertion assertion : scenario.assertions()) {
                if (assertion instanceof ApplicationAssertion
                        || assertion instanceof EvidenceAssertion evidence && evidence.requiresWorkload()) {
                    return invalid("assertion " + assertion.name() + " reads what the workload reports and the run has "
                            + "no workload to observe (no workload)");
                }
            }
            for (Step step : Steps.flatten(scenario.steps())) {
                if (step instanceof Step.AwaitObservation || step instanceof Step.AwaitIncrementalFetch || step instanceof Step.AwaitHold || step instanceof Step.ReleaseHold) {
                    return invalid("a " + step.getClass().getSimpleName() + " awaits traffic and the run has no workload to produce it, so it "
                            + "could never be satisfied");
                }
            }
        } else {
            ClientProfile declared = scenario.compatibility().client();
            if (declared.declared() && !declared.equals(client)) {
                return invalid("the scenario's compatibility was settled against client profile " + declared
                        + " but the workload declares " + client);
            }
        }
        return Optional.empty();
    }

    private static Optional<ScenarioOutcome> invalid(String detail) {
        return Optional.of(new ScenarioOutcome.Invalid(detail));
    }
}
