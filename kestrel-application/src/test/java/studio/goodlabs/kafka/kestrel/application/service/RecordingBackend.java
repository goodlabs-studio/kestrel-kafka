package studio.goodlabs.kafka.kestrel.application.service;

import studio.goodlabs.kafka.kestrel.application.port.out.ArmedRule;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterBackend;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterMutationPort;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterObservationPort;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.CompatibilityResolution;
import studio.goodlabs.kafka.kestrel.application.port.out.FaultInjectionPort;
import studio.goodlabs.kafka.kestrel.application.port.out.PreflightResult;
import studio.goodlabs.kafka.kestrel.application.port.out.StateInspectionPort;
import studio.goodlabs.kafka.kestrel.domain.capability.BackendCapabilities;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClusterCompatibility;
import studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.cluster.BootstrapEndpoints;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSessionId;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateSnapshot;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Flow;
import java.util.concurrent.atomic.AtomicInteger;

/** A scriptable backend that records which lifecycle operations were invoked. */
final class RecordingBackend implements ClusterBackend {

    PreflightResult preflightResult = new PreflightResult.Supported();
    BackendCapabilities sessionCapabilities = BackendCapabilities.none();
    BackendError startFailure;
    BackendError preflightFailure;
    /** What the service asked preflight about, so tests can see what was derived. */
    Set<CapabilityRequirement> lastRequired = Set.of();

    /** What the backend answers about compatibility; null keeps the interface default (it reports none). */
    CompatibilityResolution compatibilityResolution;
    /** What the started session reports as its effective compatibility. */
    Optional<ClusterCompatibility> effectiveCompatibility = Optional.empty();

    final AtomicInteger resolveCalls = new AtomicInteger();
    final AtomicInteger preflightCalls = new AtomicInteger();
    final AtomicInteger startCalls = new AtomicInteger();
    final AtomicInteger armCalls = new AtomicInteger();
    final AtomicInteger sessionsClosed = new AtomicInteger();

    @Override
    public BackendCapabilities capabilities() {
        return sessionCapabilities;
    }

    @Override
    public CompatibilityResolution resolveCompatibility(
            ClusterSpecification spec, Set<CompatibilityRequirement> brokerRequirements) {
        resolveCalls.incrementAndGet();
        return compatibilityResolution != null
                ? compatibilityResolution
                : ClusterBackend.super.resolveCompatibility(spec, brokerRequirements);
    }

    @Override
    public PreflightResult preflight(ClusterSpecification spec, Set<CapabilityRequirement> required) {
        preflightCalls.incrementAndGet();
        lastRequired = required;
        if (preflightFailure != null) {
            throw preflightFailure;
        }
        return preflightResult;
    }

    @Override
    public ClusterSession start(ClusterSpecification spec) {
        startCalls.incrementAndGet();
        if (startFailure != null) {
            throw startFailure;
        }
        return new Session();
    }

    private final class Session implements ClusterSession {

        @Override
        public ClusterSessionId id() {
            return new ClusterSessionId("recording-session");
        }

        @Override
        public BootstrapEndpoints bootstrapEndpoints() {
            return new BootstrapEndpoints(List.of("localhost:0"));
        }

        @Override
        public BackendCapabilities runtimeCapabilities() {
            return sessionCapabilities;
        }

        @Override
        public Optional<ClusterCompatibility> effectiveCompatibility() {
            return effectiveCompatibility;
        }

        @Override
        public FaultInjectionPort faults() {
            return new FaultInjectionPort() {
                @Override
                public ArmedRule arm(FaultRule rule) {
                    armCalls.incrementAndGet();
                    return ArmedRule.acknowledged(rule.id());
                }

                @Override
                public void disarm(RuleId id) {}
            };
        }

        @Override
        public ClusterMutationPort mutations() {
            return (ClusterMutation mutation) -> {};
        }

        @Override
        public ClusterObservationPort observations() {
            return position -> (Flow.Publisher<ScenarioEvent>) subscriber -> {};
        }

        @Override
        public StateInspectionPort state() {
            return (StateQuery query) -> new StateSnapshot() {};
        }

        @Override
        public void close() {
            sessionsClosed.incrementAndGet();
        }
    }
}
