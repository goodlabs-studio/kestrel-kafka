package studio.goodlabs.kafka.kestrel.application.service;

import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;

/**
 * Executes a scenario's steps and assertions on a session that has already passed the
 * capability gate. {@link StepScenarioRunner} is the step engine; {@link ScenarioExecutionService}
 * takes a runner so the gate and lifecycle stay separate from execution.
 *
 * <p>A runner may close the session once it has finished with the cluster (the step engine does,
 * because closing is how a backend says its trace is complete); the service closes it again, which
 * is a no-op.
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
