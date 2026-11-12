package studio.goodlabs.kafka.kestrel.application.service;

import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import studio.goodlabs.kafka.kestrel.application.port.in.ExecuteScenario;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterBackend;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.CompatibilityRegistry;
import studio.goodlabs.kafka.kestrel.application.port.out.PreflightResult;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClusterCompatibility;
import studio.goodlabs.kafka.kestrel.domain.scenario.PremiseEvaluator;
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

    private enum Stage {
        PREFLIGHT,
        START,
        RUN
    }

    private final ClusterBackend backend;
    private final ScenarioRunner runner;
    private final CompatibilityGate compatibility;
    private final PremiseTrace trace;

    /** A service whose registry knows nothing: compatibility requirements it cannot settle stay unknown. */
    public ScenarioExecutionService(ClusterBackend backend, ScenarioRunner runner) {
        this(backend, runner, CompatibilityRegistry.knowingNothing());
    }

    public ScenarioExecutionService(ClusterBackend backend, ScenarioRunner runner, CompatibilityRegistry registry) {
        this(backend, runner, registry, null);
    }

    /** {@code trace} may be null: a scenario whose variant has runtime premises is then {@code Unsupported}. */
    public ScenarioExecutionService(
            ClusterBackend backend, ScenarioRunner runner, CompatibilityRegistry registry, PremiseTrace trace) {
        this.backend = Objects.requireNonNull(backend, "backend");
        this.runner = Objects.requireNonNull(runner, "runner");
        this.compatibility = new CompatibilityGate(Objects.requireNonNull(registry, "registry"));
        this.trace = trace;
    }

    @Override
    public ScenarioResult run(Scenario scenario) {
        if (scenario.isResolved()) {
            // Selection needs every variant to know none other applies; a resolved plan has lost them.
            return new ScenarioResult(
                    new ScenarioOutcome.Invalid("scenario " + scenario.name() + " is already resolved to a variant ("
                            + scenario.resolvedFrom().orElseThrow() + "); submit the scenario with all its variants, "
                            + "so that exactly one is selected"),
                    Optional.empty());
        }
        AtomicReference<VariantSelection> selected = new AtomicReference<>();
        ScenarioOutcome outcome = execute(scenario, selected);
        return new ScenarioResult(outcome, Optional.ofNullable(selected.get()));
    }

    private ScenarioOutcome execute(Scenario scenario, AtomicReference<VariantSelection> selected) {
        Stage stage = Stage.PREFLIGHT;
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
                if (trace == null) {
                    return new ScenarioOutcome.Unsupported(
                            Set.of(),
                            UnsupportedStage.PREFLIGHT,
                            "the scenario has runtime premises that cannot be verified: no observed trace is available");
                }
            }

            PreflightResult preflight = backend.preflight(resolved.cluster(), required);
            if (preflight instanceof PreflightResult.Unsupported unsupported) {
                return new ScenarioOutcome.Unsupported(
                        unsupported.missing(), UnsupportedStage.PREFLIGHT, unsupported.reason());
            }

            stage = Stage.START;
            try (ClusterSession session = backend.start(resolved.cluster())) {
                Set<CapabilityId> missing = session.runtimeCapabilities().missing(required);
                if (!missing.isEmpty()) {
                    return new ScenarioOutcome.Unsupported(
                            missing, UnsupportedStage.RUNTIME, "session does not support " + missing);
                }

                Optional<ClusterCompatibility> promised = negotiation.promised();
                if (promised.isPresent()) {
                    Optional<ScenarioOutcome> broken = compatibility.verify(resolved, session, promised.get());
                    if (broken.isPresent()) {
                        return broken.get();
                    }
                }

                // Negotiation succeeded. From here the backend has promised every required capability.
                stage = Stage.RUN;
                ScenarioOutcome outcome = runner.run(resolved, session);
                Optional<ScenarioOutcome> rejected = rejectNegotiationOutcome(outcome);
                if (rejected.isPresent()) {
                    return rejected.get();
                }
                return premises.isEmpty() ? outcome : checkPremises(premises, outcome, session);
            }
        } catch (BackendError.CapabilityMissing e) {
            return capabilityMissing(e, stage);
        } catch (BackendError.Cancelled e) {
            return new ScenarioOutcome.Cancelled(e.getMessage());
        } catch (BackendError e) {
            return new ScenarioOutcome.InfrastructureError(e.getClass().getSimpleName() + ": " + e.getMessage());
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

    /**
     * Runtime premises can only contradict the selection. A run that passed or failed on a
     * workload that did not do what the variant assumed says nothing about the property, so it is
     * {@code Invalid}: a defect in the scenario or its workload configuration, never a pass. Any
     * other outcome (unsupported, cancelled, infrastructure) already says the run did not complete.
     */
    private ScenarioOutcome checkPremises(List<RuntimePremise> premises, ScenarioOutcome outcome, ClusterSession session) {
        if (!(outcome instanceof ScenarioOutcome.Passed) && !(outcome instanceof ScenarioOutcome.Failed)) {
            return outcome;
        }
        List<String> violated = PremiseEvaluator.violations(premises, trace.observed(session));
        if (violated.isEmpty()) {
            return outcome;
        }
        return new ScenarioOutcome.Invalid(
                "a runtime premise of the selected variant was violated, so the run says nothing about the "
                        + "property under test (the workload did not do what the variant assumed): " + violated);
    }

    private static ScenarioOutcome capabilityMissing(BackendError.CapabilityMissing e, Stage stage) {
        if (stage == Stage.PREFLIGHT) {
            return new ScenarioOutcome.Unsupported(e.missing(), UnsupportedStage.PREFLIGHT, e.getMessage());
        }
        if (stage == Stage.START) {
            return new ScenarioOutcome.Unsupported(e.missing(), UnsupportedStage.RUNTIME, e.getMessage());
        }
        // Rejected while running, after negotiation succeeded. Whichever capability it names, the
        // scenario should not have got this far: either the backend broke a promise, or the
        // operation needed something the scenario did not require. Neither is a skippable result.
        return new ScenarioOutcome.InfrastructureError("capability rejected after negotiation succeeded "
                + "(a backend contract violation, or an operation the scenario did not require): "
                + e.missing() + ": " + e.getMessage());
    }
}
