package studio.goodlabs.kafka.kestrel.application.service;

import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;

/**
 * Executes a scenario's steps and assertions on a session that has already passed the
 * capability gate. The step engine is not built yet; {@link ScenarioExecutionService} takes
 * a runner so the gate and lifecycle can be built and tested first.
 */
@FunctionalInterface
public interface ScenarioRunner {

    ScenarioOutcome run(Scenario scenario, ClusterSession session);
}
