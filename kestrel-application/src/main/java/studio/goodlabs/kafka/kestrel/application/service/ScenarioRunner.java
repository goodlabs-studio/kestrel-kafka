package studio.goodlabs.kafka.kestrel.application.service;

import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;

/**
 * Executes a scenario's steps and assertions on a session that has already passed the
 * capability gate. The step engine is not built yet; {@link ScenarioExecutionService} takes
 * a runner so the gate and lifecycle can be built and tested first.
 *
 * <p>Support and applicability are settled before a runner is called, so it must not return
 * {@code Unsupported} or {@code Inapplicable}; the service reports either as an
 * {@code InfrastructureError}. A runner that finds a capability missing mid-run throws
 * {@code BackendError.CapabilityMissing}, which is handled the same way.
 */
@FunctionalInterface
public interface ScenarioRunner {

    ScenarioOutcome run(Scenario scenario, ClusterSession session);
}
