// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.port.in;

import studio.goodlabs.kafka.kestrel.application.port.Spi;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioResult;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;

/** Runs one scenario against the configured backend. */
@Spi
public interface ExecuteScenario {

    /**
     * Always returns a result: failures to run are reported as outcomes, not thrown. The result
     * records the selected variant and the compatibility reasoning behind it, when the scenario
     * has variants.
     */
    ScenarioResult run(Scenario scenario);

    /**
     * Like {@link #run(Scenario)}, and records what becomes of each step into {@code progress} as the run goes, so a caller
     * can read it while the run is in flight (the returned result carries the final one). An implementation that does not
     * report steps ignores {@code progress}.
     */
    default ScenarioResult run(Scenario scenario, StepProgress progress) {
        return run(scenario);
    }

    /** The outcome alone, for callers that do not report how the scenario was resolved. */
    default ScenarioOutcome execute(Scenario scenario) {
        return run(scenario).outcome();
    }
}
