package studio.goodlabs.kafka.kestrel.application.port.in;

import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioResult;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;

/** Runs one scenario against the configured backend. */
public interface ExecuteScenario {

    /**
     * Always returns a result: failures to run are reported as outcomes, not thrown. The result
     * records the selected variant and the compatibility reasoning behind it, when the scenario
     * has variants.
     */
    ScenarioResult run(Scenario scenario);

    /** The outcome alone, for callers that do not report how the scenario was resolved. */
    default ScenarioOutcome execute(Scenario scenario) {
        return run(scenario).outcome();
    }
}
