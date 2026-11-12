package studio.goodlabs.kafka.kestrel.bootstrap;

import studio.goodlabs.kafka.kestrel.adapters.compatibility.VerifiedCompatibilityRegistry;
import studio.goodlabs.kafka.kestrel.application.port.in.ExecuteScenario;
import studio.goodlabs.kafka.kestrel.application.service.ScenarioExecutionService;
import studio.goodlabs.kafka.kestrel.application.service.ScenarioRunner;
import java.util.Map;

/** Wires the application to a chosen backend. The only place that connects ports to implementations. */
public final class KestrelBootstrap {

    private KestrelBootstrap() {}

    public static ExecuteScenario executeScenarioOn(
            BackendRegistry registry, String backendName, Map<String, String> config, ScenarioRunner runner) {
        return new ScenarioExecutionService(
                registry.create(backendName, config), runner, new VerifiedCompatibilityRegistry());
    }
}
