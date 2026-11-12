package studio.goodlabs.kafka.kestrel.application.service;

import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import studio.goodlabs.kafka.kestrel.application.port.in.ExecuteScenario;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterBackend;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.CompatibilityRegistry;
import studio.goodlabs.kafka.kestrel.application.port.out.PreflightResult;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClusterCompatibility;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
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
 *   <li>Hand the session to the {@link ScenarioRunner}.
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
    public ScenarioOutcome execute(Scenario scenario) {
        Set<CapabilityRequirement> required = scenario.requiredCapabilities();
        Stage stage = Stage.PREFLIGHT;
        try {
            CompatibilityGate.Negotiation negotiation = compatibility.negotiate(backend, scenario);
            if (negotiation.outcome().isPresent()) {
                return negotiation.outcome().get();
            }

            PreflightResult preflight = backend.preflight(scenario.cluster(), required);
            if (preflight instanceof PreflightResult.Unsupported unsupported) {
                return new ScenarioOutcome.Unsupported(
                        unsupported.missing(), UnsupportedStage.PREFLIGHT, unsupported.reason());
            }

            stage = Stage.START;
            try (ClusterSession session = backend.start(scenario.cluster())) {
                Set<CapabilityId> missing = session.runtimeCapabilities().missing(required);
                if (!missing.isEmpty()) {
                    return new ScenarioOutcome.Unsupported(
                            missing, UnsupportedStage.RUNTIME, "session does not support " + missing);
                }

                Optional<ClusterCompatibility> promised = negotiation.promised();
                if (promised.isPresent()) {
                    Optional<ScenarioOutcome> broken = compatibility.verify(scenario, session, promised.get());
                    if (broken.isPresent()) {
                        return broken.get();
                    }
                }

                // Negotiation succeeded. From here the backend has promised every required capability.
                stage = Stage.RUN;
                return runner.run(scenario, session);
            }
        } catch (BackendError.CapabilityMissing e) {
            return capabilityMissing(e, stage);
        } catch (BackendError.Cancelled e) {
            return new ScenarioOutcome.Cancelled(e.getMessage());
        } catch (BackendError e) {
            return new ScenarioOutcome.InfrastructureError(e.getClass().getSimpleName() + ": " + e.getMessage());
        }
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
