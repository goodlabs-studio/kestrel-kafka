package studio.goodlabs.kafka.kestrel.application.service;

import studio.goodlabs.kafka.kestrel.application.port.in.ExecuteScenario;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterBackend;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.PreflightResult;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.outcome.UnsupportedStage;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;
import java.util.Objects;
import java.util.Set;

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
 * Backend errors map to outcomes without being collapsed: missing capability to
 * {@code Unsupported}, cancellation to {@code Cancelled}, anything else to
 * {@code InfrastructureError}. None of them can produce a pass.
 */
public final class ScenarioExecutionService implements ExecuteScenario {

    private final ClusterBackend backend;
    private final ScenarioRunner runner;

    public ScenarioExecutionService(ClusterBackend backend, ScenarioRunner runner) {
        this.backend = Objects.requireNonNull(backend, "backend");
        this.runner = Objects.requireNonNull(runner, "runner");
    }

    @Override
    public ScenarioOutcome execute(Scenario scenario) {
        try {
            PreflightResult preflight = backend.preflight(scenario.cluster(), scenario.requirements());
            if (preflight instanceof PreflightResult.Unsupported unsupported) {
                return new ScenarioOutcome.Unsupported(
                        unsupported.missing(), UnsupportedStage.PREFLIGHT, unsupported.reason());
            }

            try (ClusterSession session = backend.start(scenario.cluster())) {
                Set<CapabilityId> missing = session.runtimeCapabilities().missing(scenario.requirements());
                if (!missing.isEmpty()) {
                    return new ScenarioOutcome.Unsupported(
                            missing, UnsupportedStage.RUNTIME, "session does not support " + missing);
                }
                return runner.run(scenario, session);
            }
        } catch (BackendError.CapabilityMissing e) {
            return new ScenarioOutcome.Unsupported(e.missing(), UnsupportedStage.RUNTIME, e.getMessage());
        } catch (BackendError.Cancelled e) {
            return new ScenarioOutcome.Cancelled(e.getMessage());
        } catch (BackendError e) {
            return new ScenarioOutcome.InfrastructureError(e.getClass().getSimpleName() + ": " + e.getMessage());
        }
    }
}
