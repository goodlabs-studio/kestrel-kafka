package studio.goodlabs.kafka.kestrel.bootstrap;

import studio.goodlabs.kafka.kestrel.adapters.compatibility.VerifiedCompatibilityRegistry;
import studio.goodlabs.kafka.kestrel.application.port.in.ExecuteScenario;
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

    private static ExecuteScenario wire(
            BackendRegistry registry, String backendName, Map<String, String> config, StepScenarioRunner runner) {
        return new ScenarioExecutionService(
                registry.create(backendName, config), runner, new VerifiedCompatibilityRegistry());
    }
}
