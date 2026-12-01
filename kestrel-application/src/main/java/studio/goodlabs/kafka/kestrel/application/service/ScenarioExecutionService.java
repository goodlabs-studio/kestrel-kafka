// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.service;

import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import studio.goodlabs.kafka.kestrel.application.port.in.ExecuteScenario;
import studio.goodlabs.kafka.kestrel.application.port.in.StepProgress;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterBackend;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.CompatibilityRegistry;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClusterCompatibility;
import studio.goodlabs.kafka.kestrel.domain.compatibility.RuntimePremise;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioResult;
import studio.goodlabs.kafka.kestrel.domain.outcome.VariantSelection;
import studio.goodlabs.kafka.kestrel.domain.outcome.UnsupportedStage;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;

/**
 * Owns the lifecycle of a scenario's cluster and gates execution on Kafka compatibility and on
 * capabilities. Compatibility (ADR-0007) is a separate axis and is settled first, entirely before
 * anything is provisioned, by {@link CompatibilityGate}: a target that cannot meet the scenario's
 * requirements is {@code Inapplicable}, one the backend cannot present is {@code Unsupported}, and
 * after start a session that deviates from what the backend promised is an
 * {@code InfrastructureError}. Then capabilities:
 *
 * <ol>
 *   <li>Preflight, before anything is provisioned. A miss is {@code Unsupported(PREFLIGHT)}
 *       and the backend is never started.
 *   <li>Start a session. A session that lacks a required capability is
 *       {@code Unsupported(RUNTIME)} and is closed without arming anything.
 *   <li>Hand the session to the {@link ScenarioRunner}. Its outcome cannot be {@code Unsupported}
 *       or {@code Inapplicable}: negotiation has settled both, so a runner that returns one is an
 *       {@code InfrastructureError}, never a skippable result.
 * </ol>
 *
 * <p>The capabilities checked are {@link Scenario#requiredCapabilities()}: derived from the
 * scenario's steps and assertions, plus any it states, so a scenario cannot under-declare.
 *
 * <p>Backend errors map to outcomes without being collapsed: cancellation to
 * {@code Cancelled}, anything else to {@code InfrastructureError}. A missing capability is
 * {@code Unsupported} only while it is being <em>negotiated</em> (preflight, and starting the
 * session). Once negotiation succeeded, a scenario is executing and any {@code CapabilityMissing}
 * is an {@code InfrastructureError}, whichever capability it names: either the backend broke a
 * promise, or the operation needed something the scenario did not require. Reporting either as
 * {@code Unsupported} would let a suite that skips unsupported scenarios hide a defect. None of
 * these outcomes can produce a pass.
 */
public final class ScenarioExecutionService implements ExecuteScenario {

    private final ClusterBackend backend;
    private final ScenarioRunner runner;
    private final CompatibilityGate compatibility;
    private final ClusterGate cluster = new ClusterGate();

    /** A service whose registry knows nothing: compatibility requirements it cannot settle stay unknown. */
    public ScenarioExecutionService(ClusterBackend backend, ScenarioRunner runner) {
        this(backend, runner, CompatibilityRegistry.knowingNothing());
    }

    public ScenarioExecutionService(ClusterBackend backend, ScenarioRunner runner, CompatibilityRegistry registry) {
        this.backend = Objects.requireNonNull(backend, "backend");
        this.runner = Objects.requireNonNull(runner, "runner");
        this.compatibility = new CompatibilityGate(Objects.requireNonNull(registry, "registry"));
    }

    @Override
    public ScenarioResult run(Scenario scenario) {
        return run(scenario, StepProgress.create());
    }

    @Override
    public ScenarioResult run(Scenario scenario, StepProgress progress) {
        try {
            if (scenario.isResolved()) {
                // Selection needs every variant to know none other applies; a resolved plan has lost them.
                return new ScenarioResult(
                        new ScenarioOutcome.Invalid("scenario " + scenario.name() + " is already resolved to a variant ("
                                + scenario.resolvedFrom().orElseThrow() + "); submit the scenario with all its variants, "
                                + "so that exactly one is selected"),
                        Optional.empty());
            }
            Optional<ScenarioOutcome> invalid = invalidDefinition(scenario);
            if (invalid.isPresent()) {
                return new ScenarioResult(invalid.get(), Optional.empty());
            }
            AtomicReference<VariantSelection> selected = new AtomicReference<>();
            ScenarioOutcome outcome = execute(scenario, selected, progress);
            progress.finish();
            return new ScenarioResult(outcome, Optional.ofNullable(selected.get()), progress.snapshot(), progress.evidence());
        } finally {
            progress.finish();
        }
    }

    /**
     * A definition the runner cannot run as described is {@code Invalid} before any backend is asked (DEC-D16): it
     * takes precedence over {@code Inapplicable} and {@code Unsupported}. Every variant is checked, because a variant
     * that is invalid is a defect of the definition whichever one a target would select.
     */
    private Optional<ScenarioOutcome> invalidDefinition(Scenario scenario) {
        if (!scenario.hasVariants()) {
            return runner.validate(scenario);
        }
        for (var variant : scenario.variants()) {
            Optional<ScenarioOutcome> invalid = runner.validate(scenario.resolve(variant));
            if (invalid.isPresent() && invalid.get() instanceof ScenarioOutcome.Invalid detail) {
                return Optional.of(new ScenarioOutcome.Invalid("variant " + variant.name() + ": " + detail.detail()));
            }
        }
        return Optional.empty();
    }

    private ScenarioOutcome execute(Scenario scenario, AtomicReference<VariantSelection> selected, StepProgress progress) {
        ClusterGate.Stage stage = ClusterGate.Stage.PREFLIGHT;
        try {
            CompatibilityGate.Negotiation negotiation = compatibility.negotiate(backend, scenario);
            negotiation.selection().ifPresent(selected::set);
            if (negotiation.outcome().isPresent()) {
                return negotiation.outcome().get();
            }
            // From here on the scenario is the one that runs: resolved to its selected variant, if it had any.
            Scenario resolved = negotiation.scenario().orElseThrow();
            List<RuntimePremise> premises = resolved.premises();
            Set<CapabilityRequirement> required = new LinkedHashSet<>(resolved.requiredCapabilities());
            if (!premises.isEmpty()) {
                if (!runner.verifiesPremises()) {
                    return new ScenarioOutcome.Unsupported(
                            Set.of(),
                            UnsupportedStage.PREFLIGHT,
                            "the scenario has runtime premises that cannot be verified: the scenario runner does not "
                                    + "check them on a complete trace of its own run");
                }
            }

            Optional<ClusterCompatibility> promised = negotiation.promised();
            ClusterGate.Opening opening = cluster.open(backend, resolved.cluster(), required, session ->
                    promised.isPresent() ? compatibility.verify(resolved, session, promised.get()) : Optional.empty());
            if (opening instanceof ClusterGate.Opening.Stopped stopped) {
                return stopped.outcome();
            }

            // Negotiation succeeded. From here the backend has promised every required capability.
            stage = ClusterGate.Stage.RUN;
            try (ClusterSession session = ((ClusterGate.Opening.Ready) opening).session()) {
                ScenarioOutcome outcome = runner.run(resolved, session, progress);
                Optional<ScenarioOutcome> rejected = rejectNegotiationOutcome(outcome);
                if (rejected.isPresent()) {
                    return rejected.get();
                }
                return outcome;
            }
        } catch (BackendError e) {
            return ClusterGate.failed(e, stage);
        }
    }

    /**
     * Applicability and support are settled by negotiation, before the runner is called. A runner
     * that returns {@code Unsupported} or {@code Inapplicable} anyway would hand a suite that skips
     * those outcomes a way to hide a defect, so it is an {@code InfrastructureError}: either the
     * runner or the negotiation is wrong, and neither is a skippable result.
     */
    private static Optional<ScenarioOutcome> rejectNegotiationOutcome(ScenarioOutcome outcome) {
        if (outcome == null) {
            return Optional.of(new ScenarioOutcome.InfrastructureError("the scenario runner returned no outcome"));
        }
        if (outcome instanceof ScenarioOutcome.Unsupported || outcome instanceof ScenarioOutcome.Inapplicable) {
            return Optional.of(new ScenarioOutcome.InfrastructureError("the scenario runner returned "
                    + outcome.getClass().getSimpleName() + " after negotiation succeeded; support and applicability "
                    + "are settled before the runner is called, so this is a runner or negotiation defect: " + outcome));
        }
        return Optional.empty();
    }
}
