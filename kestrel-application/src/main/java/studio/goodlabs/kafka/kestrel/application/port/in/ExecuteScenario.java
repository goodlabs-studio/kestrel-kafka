package studio.goodlabs.kafka.kestrel.application.port.in;

import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;

/** Runs one scenario against the configured backend. */
public interface ExecuteScenario {

    /** Always returns an outcome: failures to run are reported as outcomes, not thrown. */
    ScenarioOutcome execute(Scenario scenario);
}
