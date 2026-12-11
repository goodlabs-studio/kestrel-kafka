// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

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
import studio.goodlabs.kafka.kestrel.domain.state.StateRequest;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Flow;
import java.util.concurrent.atomic.AtomicInteger;

/** A scriptable backend that records which lifecycle operations were invoked. */
final class RecordingBackend implements ClusterBackend {
        /** A test double or stub states no implementation version: unknown, explicitly. */
        @Override public java.util.Optional<String> implementationVersion() { return java.util.Optional.empty(); }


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
    /** What happened, in the order it happened, for tests that assert an order ("close" is added when a close is confirmed). */
    final java.util.List<String> events = new java.util.concurrent.CopyOnWriteArrayList<>();

    /** What a mutation does when it is executed; the default applies it. Scripted to fail in a chosen way. */
    java.util.function.Consumer<ClusterMutation> mutationScript = mutation -> {};
    /** What a result-bearing mutation answers; null means the default port behavior (refuse). */
    java.util.function.Function<ClusterMutation, studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutationResult> resultScript;
    /** Every mutation that reached the backend, in order. */
    final java.util.List<ClusterMutation> mutationsReceived = new java.util.concurrent.CopyOnWriteArrayList<>();
    /** What a disarm does; the default accepts it. */
    java.util.function.Consumer<RuleId> disarmScript = id -> {};

    /** How many closes fail with a timeout before one succeeds; a failed close releases nothing. */
    final AtomicInteger closeFailures = new AtomicInteger();
    /** A session that, like some backends', cannot be asked about itself once it is closed. */
    boolean accessorsFailAfterClose;
    /** Thrown when the session is asked where it listens, to model a session that is unreadable as it opens. */
    BackendError endpointsFailure;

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

        private volatile boolean closed;

        private void readable() {
            if (closed && accessorsFailAfterClose) {
                throw new IllegalStateException("the session is closed and cannot be read");
            }
        }

        @Override
        public ClusterSessionId id() {
            readable();
            return new ClusterSessionId("recording-session");
        }

        @Override
        public BootstrapEndpoints bootstrapEndpoints() {
            readable();
            if (endpointsFailure != null) {
                throw endpointsFailure;
            }
            return new BootstrapEndpoints(List.of("localhost:0"));
        }

        @Override
        public BackendCapabilities runtimeCapabilities() {
            readable();
            return sessionCapabilities;
        }

        @Override
        public Optional<ClusterCompatibility> effectiveCompatibility() {
            readable();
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
                public void disarm(RuleId id) {
                    disarmScript.accept(id);
                }
            };
        }

        @Override
        public ClusterMutationPort mutations() {
            return new ClusterMutationPort() {
                @Override public void execute(ClusterMutation mutation) {
                    mutationsReceived.add(mutation);
                    mutationScript.accept(mutation);
                }
                @Override public studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutationResult executeWithResult(ClusterMutation mutation) {
                    if (resultScript == null) return ClusterMutationPort.super.executeWithResult(mutation);
                    mutationsReceived.add(mutation);
                    return resultScript.apply(mutation);
                }
            };
        }

        @Override
        public ClusterObservationPort observations() {
            return position -> (Flow.Publisher<ScenarioEvent>) subscriber -> {};
        }

        @Override
        public StateInspectionPort state() {
            return (StateRequest request) -> {
                throw new BackendError.CapabilityMissing(
                        java.util.Set.of(studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities.STATE_INSPECTION),
                        "no state");
            };
        }

        @Override
        public void close() {
            if (closeFailures.getAndUpdate(n -> n > 0 ? n - 1 : 0) > 0) {
                throw new BackendError.Timeout("the backend did not confirm the close");
            }
            closed = true;
            events.add("close");
            sessionsClosed.incrementAndGet();
        }
    }
}
