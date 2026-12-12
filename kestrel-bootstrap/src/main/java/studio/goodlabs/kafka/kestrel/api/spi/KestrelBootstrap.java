// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.api.spi;

import studio.goodlabs.kafka.kestrel.adapters.compatibility.VerifiedCompatibilityRegistry;
import studio.goodlabs.kafka.kestrel.application.port.in.ExecuteScenario;
import studio.goodlabs.kafka.kestrel.application.port.in.OpenCluster;
import studio.goodlabs.kafka.kestrel.application.service.ClusterOpeningService;
import studio.goodlabs.kafka.kestrel.application.service.ScenarioExecutionService;
import studio.goodlabs.kafka.kestrel.application.port.out.WorkloadDriver;
import studio.goodlabs.kafka.kestrel.application.service.StepScenarioRunner;
import java.util.Map;
import java.util.Optional;
import java.util.function.Consumer;
import studio.goodlabs.kafka.kestrel.bootstrap.BackendRegistry;

/** Wires the application to a chosen backend. The only place that connects ports to implementations. */
public final class KestrelBootstrap {

    private KestrelBootstrap() {}

    /** For scenarios that need no workload of their own: faults, mutations and protocol assertions only. */
    public static ExecuteScenario executeScenarioOn(BackendRegistry registry, String backendName, Map<String, String> config) {
        return wire(registry, backendName, config, StepScenarioRunner.withoutWorkload(), ignored -> {});
    }

    /**
     * As above, and {@code implementationVersion} is told the backend's implementation version (empty when the backend states that it
     * does not know it) as soon as the backend exists and before it runs anything, for the run's provenance.
     */
    public static ExecuteScenario executeScenarioOn(
            BackendRegistry registry, String backendName, Map<String, String> config, Consumer<Optional<String>> implementationVersion) {
        return wire(registry, backendName, config, StepScenarioRunner.withoutWorkload(), implementationVersion);
    }

    /**
     * For scenarios whose assertions are about a client the caller supplies. How a scenario is executed is the
     * step engine's, not something a caller provides (ADR-0012).
     */
    public static ExecuteScenario executeScenarioOn(
            BackendRegistry registry, String backendName, Map<String, String> config, WorkloadDriver workload) {
        return wire(registry, backendName, config, StepScenarioRunner.withWorkload(workload), ignored -> {});
    }

    /** As the workload overload, reporting the backend's implementation version like {@link #executeScenarioOn(BackendRegistry, String, Map, Consumer)}. */
    public static ExecuteScenario executeScenarioOn(
            BackendRegistry registry, String backendName, Map<String, String> config, WorkloadDriver workload,
            Consumer<Optional<String>> implementationVersion) {
        return wire(registry, backendName, config, StepScenarioRunner.withWorkload(workload), implementationVersion);
    }

    /**
     * Like the workload overload, with a source of external signals for the scenarios whose steps wait for them (D8-09,
     * D9-19). A signal is a claim of the caller about its own traffic, never evidence.
     */
    public static ExecuteScenario executeScenarioOn(
            BackendRegistry registry, String backendName, Map<String, String> config, WorkloadDriver workload,
            studio.goodlabs.kafka.kestrel.application.port.out.ExternalSignals signals) {
        return wire(registry, backendName, config, StepScenarioRunner.withWorkload(workload).withSignals(signals), ignored -> {});
    }

    /** As the signals overload, reporting the backend's implementation version like {@link #executeScenarioOn(BackendRegistry, String, Map, Consumer)}. */
    public static ExecuteScenario executeScenarioOn(
            BackendRegistry registry, String backendName, Map<String, String> config, WorkloadDriver workload,
            studio.goodlabs.kafka.kestrel.application.port.out.ExternalSignals signals, Consumer<Optional<String>> implementationVersion) {
        return wire(registry, backendName, config, StepScenarioRunner.withWorkload(workload).withSignals(signals), implementationVersion);
    }

    /**
     * As the signals overload, measuring the run's deadlines, waits and elapsed-time obligations on {@code time} (an internal seam: a test of the
     * runner's temporal behaviour gives it a clock it controls, so an interval passes by advancing it and not by waiting).
     */
    public static ExecuteScenario executeScenarioOn(
            BackendRegistry registry, String backendName, Map<String, String> config, WorkloadDriver workload,
            studio.goodlabs.kafka.kestrel.application.port.out.ExternalSignals signals,
            studio.goodlabs.kafka.kestrel.application.service.TimeSource time, Consumer<Optional<String>> implementationVersion) {
        return wire(registry, backendName, config, StepScenarioRunner.withWorkload(workload).withSignals(signals).withTimeSource(time), implementationVersion);
    }

    /** As the workload overload, measuring the run's time on {@code time}; see the signals overload with a time source. */
    public static ExecuteScenario executeScenarioOn(
            BackendRegistry registry, String backendName, Map<String, String> config, WorkloadDriver workload,
            studio.goodlabs.kafka.kestrel.application.service.TimeSource time, Consumer<Optional<String>> implementationVersion) {
        return wire(registry, backendName, config, StepScenarioRunner.withWorkload(workload).withTimeSource(time), implementationVersion);
    }

    /**
     * For a caller that runs its own system under test against a cluster it controls, without a
     * scenario (ADR-0014). The cluster is negotiated exactly as a scenario's is.
     */
    public static OpenCluster openCluster(BackendRegistry registry, String backendName, Map<String, String> config) {
        return new ClusterOpeningService(registry.create(backendName, config), new VerifiedCompatibilityRegistry());
    }

    private static ExecuteScenario wire(
            BackendRegistry registry, String backendName, Map<String, String> config, StepScenarioRunner runner,
            Consumer<Optional<String>> implementationVersion) {
        var backend = registry.create(backendName, config);
        Optional<String> version;
        try {
            version = backend.implementationVersion();
        } catch (RuntimeException unreachable) {
            // Not knowing is not a failure of this call: a backend that cannot be reached fails the run that needs it, with its own cause.
            version = Optional.empty();
        }
        implementationVersion.accept(version);
        return registry.track(new ScenarioExecutionService(backend, runner, new VerifiedCompatibilityRegistry()));
    }
}
