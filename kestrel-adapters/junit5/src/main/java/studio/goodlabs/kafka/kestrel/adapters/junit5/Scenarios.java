// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.junit5;

import studio.goodlabs.kafka.kestrel.application.port.out.WorkloadDriver;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioResult;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;

/**
 * Runs scenarios on the backend a {@link Kestrel} annotation names, as a test method parameter. A call returns
 * only when the scenario {@code Passed}; every other outcome is thrown or aborts the test as ADR-0008 maps it, so
 * a test that ignores the return value cannot pass on a scenario that was not verified.
 */
public interface Scenarios {

    /**
     * For a scenario that needs no workload of its own: faults, mutations and protocol assertions only.
     *
     * @throws ScenarioFailedError the scenario ran and an assertion did not hold, or its deadline passed
     * @throws ScenarioNotVerifiedError unsupported, inapplicable or invalid, when the policy does not abort
     * @throws ScenarioInfrastructureException the backend could not run or observe it
     * @throws ScenarioCancelledException the run was cancelled
     * @throws org.opentest4j.TestAbortedException unsupported or inapplicable, when the policy aborts
     */
    ScenarioResult run(Scenario scenario);

    /** For a scenario whose assertions are about a client the test supplies. The outcomes are those of {@link #run(Scenario)}. */
    ScenarioResult run(Scenario scenario, WorkloadDriver workload);
}
