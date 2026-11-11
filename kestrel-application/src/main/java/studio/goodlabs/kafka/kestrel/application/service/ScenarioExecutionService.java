package studio.goodlabs.kafka.kestrel.application.service;

import java.util.LinkedHashSet;
import java.util.Objects;
import java.util.Set;
import studio.goodlabs.kafka.kestrel.application.port.in.ExecuteScenario;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterBackend;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.PreflightResult;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.outcome.UnsupportedStage;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;

/**
 * Owns the lifecycle of a scenario's cluster and gates execution on capabilities:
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
 * session). Once negotiation succeeded the backend has promised those capabilities, so a
 * rejection while running is a backend contract violation and is an {@code InfrastructureError}:
 * reporting it as {@code Unsupported} would let a suite that skips unsupported scenarios hide
 * a backend bug. None of these outcomes can produce a pass.
 */
public final class ScenarioExecutionService implements ExecuteScenario {

    private enum Stage {
        PREFLIGHT,
        START,
        RUN
    }

    private final ClusterBackend backend;
    private final ScenarioRunner runner;

    public ScenarioExecutionService(ClusterBackend backend, ScenarioRunner runner) {
        this.backend = Objects.requireNonNull(backend, "backend");
        this.runner = Objects.requireNonNull(runner, "runner");
    }

    @Override
    public ScenarioOutcome execute(Scenario scenario) {
        Set<CapabilityRequirement> required = scenario.requiredCapabilities();
        Stage stage = Stage.PREFLIGHT;
        try {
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

                // Negotiation succeeded. From here the backend has promised every required capability.
                stage = Stage.RUN;
                return runner.run(scenario, session);
            }
        } catch (BackendError.CapabilityMissing e) {
            return capabilityMissing(e, stage, required);
        } catch (BackendError.Cancelled e) {
            return new ScenarioOutcome.Cancelled(e.getMessage());
        } catch (BackendError e) {
            return new ScenarioOutcome.InfrastructureError(e.getClass().getSimpleName() + ": " + e.getMessage());
        }
    }

    private static ScenarioOutcome capabilityMissing(
            BackendError.CapabilityMissing e, Stage stage, Set<CapabilityRequirement> required) {
        if (stage == Stage.PREFLIGHT) {
            return new ScenarioOutcome.Unsupported(e.missing(), UnsupportedStage.PREFLIGHT, e.getMessage());
        }
        if (stage == Stage.START) {
            return new ScenarioOutcome.Unsupported(e.missing(), UnsupportedStage.RUNTIME, e.getMessage());
        }

        // Rejected while running. A capability that was negotiated is a promise the backend broke.
        Set<CapabilityId> negotiated = new LinkedHashSet<>();
        required.forEach(requirement -> negotiated.add(requirement.id()));
        Set<CapabilityId> broken = new LinkedHashSet<>(e.missing());
        broken.retainAll(negotiated);
        if (!broken.isEmpty()) {
            return new ScenarioOutcome.InfrastructureError("backend contract violation: it advertised " + broken
                    + " and passed negotiation, then rejected the operation: " + e.getMessage());
        }
        // Nothing negotiated was rejected, so this capability was never established.
        return new ScenarioOutcome.Unsupported(e.missing(), UnsupportedStage.RUNTIME, e.getMessage());
    }
}
