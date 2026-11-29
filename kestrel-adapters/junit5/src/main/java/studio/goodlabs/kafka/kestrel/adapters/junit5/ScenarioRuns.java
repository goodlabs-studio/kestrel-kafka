// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.junit5;

import java.util.Map;
import java.util.Objects;
import studio.goodlabs.kafka.kestrel.application.port.in.ExecuteScenario;
import studio.goodlabs.kafka.kestrel.application.port.out.WorkloadDriver;
import studio.goodlabs.kafka.kestrel.bootstrap.BackendRegistry;
import studio.goodlabs.kafka.kestrel.bootstrap.KestrelBootstrap;
import studio.goodlabs.kafka.kestrel.domain.outcome.InapplicablePolicy;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioResult;
import studio.goodlabs.kafka.kestrel.domain.outcome.SuitePolicy;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;

/** {@link Scenarios} over one registry: wires the application for each call and maps the outcome. */
final class ScenarioRuns implements Scenarios {

    private final BackendRegistry registry;
    private final String backend;
    private final Map<String, String> options;
    private final SuitePolicy unsupported;
    private final InapplicablePolicy inapplicable;

    ScenarioRuns(
            BackendRegistry registry,
            String backend,
            Map<String, String> options,
            SuitePolicy unsupported,
            InapplicablePolicy inapplicable) {
        this.registry = Objects.requireNonNull(registry, "registry");
        this.backend = Objects.requireNonNull(backend, "backend");
        this.options = Map.copyOf(options);
        this.unsupported = Objects.requireNonNull(unsupported, "unsupported");
        this.inapplicable = Objects.requireNonNull(inapplicable, "inapplicable");
    }

    @Override
    public ScenarioResult run(Scenario scenario) {
        return map(scenario, KestrelBootstrap.executeScenarioOn(registry, backend, options));
    }

    @Override
    public ScenarioResult run(Scenario scenario, WorkloadDriver workload) {
        Objects.requireNonNull(workload, "workload");
        return map(scenario, KestrelBootstrap.executeScenarioOn(registry, backend, options, workload));
    }

    private ScenarioResult map(Scenario scenario, ExecuteScenario execution) {
        return OutcomeMapping.map(scenario.name(), execution.run(scenario), unsupported, inapplicable);
    }
}
