// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.bootstrap;

import studio.goodlabs.kafka.kestrel.adapters.compatibility.VerifiedCompatibilityRegistry;
import studio.goodlabs.kafka.kestrel.application.port.in.ExecuteScenario;
import studio.goodlabs.kafka.kestrel.application.port.in.OpenCluster;
import studio.goodlabs.kafka.kestrel.application.service.ClusterOpeningService;
import studio.goodlabs.kafka.kestrel.application.service.ScenarioExecutionService;
import studio.goodlabs.kafka.kestrel.application.port.out.WorkloadDriver;
import studio.goodlabs.kafka.kestrel.application.service.StepScenarioRunner;
import java.util.Map;

/** Wires the application to a chosen backend. The only place that connects ports to implementations. */
public final class KestrelBootstrap {

    private KestrelBootstrap() {}

    /** For scenarios that need no workload of their own: faults, mutations and protocol assertions only. */
    public static ExecuteScenario executeScenarioOn(BackendRegistry registry, String backendName, Map<String, String> config) {
        return wire(registry, backendName, config, StepScenarioRunner.withoutWorkload());
    }

    /**
     * For scenarios whose assertions are about a client the caller supplies. How a scenario is executed is the
     * step engine's, not something a caller provides (ADR-0012).
     */
    public static ExecuteScenario executeScenarioOn(
            BackendRegistry registry, String backendName, Map<String, String> config, WorkloadDriver workload) {
        return wire(registry, backendName, config, StepScenarioRunner.withWorkload(workload));
    }

    /**
     * Like the workload overload, with a source of external signals for the scenarios whose steps wait for them (D8-09,
     * D9-19). A signal is a claim of the caller about its own traffic, never evidence.
     */
    public static ExecuteScenario executeScenarioOn(
            BackendRegistry registry, String backendName, Map<String, String> config, WorkloadDriver workload,
            studio.goodlabs.kafka.kestrel.application.port.out.ExternalSignals signals) {
        return wire(registry, backendName, config, StepScenarioRunner.withWorkload(workload).withSignals(signals));
    }

    /**
     * For a caller that runs its own system under test against a cluster it controls, without a
     * scenario (ADR-0014). The cluster is negotiated exactly as a scenario's is.
     */
    public static OpenCluster openCluster(BackendRegistry registry, String backendName, Map<String, String> config) {
        return new ClusterOpeningService(registry.create(backendName, config), new VerifiedCompatibilityRegistry());
    }

    private static ExecuteScenario wire(
            BackendRegistry registry, String backendName, Map<String, String> config, StepScenarioRunner runner) {
        return registry.track(new ScenarioExecutionService(
                registry.create(backendName, config), runner, new VerifiedCompatibilityRegistry()));
    }
}
