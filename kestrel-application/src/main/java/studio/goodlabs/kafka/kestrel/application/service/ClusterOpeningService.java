package studio.goodlabs.kafka.kestrel.application.service;

import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import studio.goodlabs.kafka.kestrel.application.port.in.ClusterHandle;
import studio.goodlabs.kafka.kestrel.application.port.in.ClusterOpening;
import studio.goodlabs.kafka.kestrel.application.port.in.OpenCluster;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterBackend;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterMutationPort;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterObservationPort;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.CompatibilityRegistry;
import studio.goodlabs.kafka.kestrel.application.port.out.FaultInjectionPort;
import studio.goodlabs.kafka.kestrel.domain.capability.BackendCapabilities;
import studio.goodlabs.kafka.kestrel.domain.cluster.BootstrapEndpoints;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterRequest;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSessionId;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClusterCompatibility;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;

/**
 * Opens a cluster for a caller that drives it itself (ADR-0014). It negotiates exactly as
 * {@link ScenarioExecutionService} does, because it uses the same two gates: {@link CompatibilityGate}
 * settles Kafka compatibility, then {@link ClusterGate} the capabilities, before anything is
 * provisioned and again on the started session. Nothing else is shared: there is no runner and no
 * premise, and the caller owns the session once it is open.
 */
public final class ClusterOpeningService implements OpenCluster {

    /**
     * The compatibility gate decides over a scenario, and an opener needs the same decisions, so
     * the request is put to it as a scenario with nothing to run. It never leaves this class.
     */
    private static final Duration NO_RUN = Duration.ofSeconds(1);

    private final ClusterBackend backend;
    private final CompatibilityGate compatibility;
    private final ClusterGate gate = new ClusterGate();

    public ClusterOpeningService(ClusterBackend backend, CompatibilityRegistry registry) {
        this.backend = Objects.requireNonNull(backend, "backend");
        this.compatibility = new CompatibilityGate(Objects.requireNonNull(registry, "registry"));
    }

    @Override
    public ClusterOpening open(ClusterRequest request) {
        Scenario asked = new Scenario(
                "open-cluster",
                request.cluster(),
                request.requirements(),
                List.of(),
                List.of(),
                NO_RUN,
                request.compatibility());
        try {
            CompatibilityGate.Negotiation negotiation = compatibility.negotiate(backend, asked);
            if (negotiation.outcome().isPresent()) {
                return unopened(negotiation.outcome().get());
            }
            Scenario resolved = negotiation.scenario().orElseThrow();
            Optional<ClusterCompatibility> promised = negotiation.promised();
            ClusterGate.Opening opening = gate.open(
                    backend,
                    resolved.cluster(),
                    request.requirements(),
                    session -> promised.isPresent()
                            ? compatibility.verify(resolved, session, promised.get())
                            : Optional.empty());
            if (opening instanceof ClusterGate.Opening.Stopped stopped) {
                return unopened(stopped.outcome());
            }
            return new ClusterOpening.Opened(new OpenHandle(((ClusterGate.Opening.Ready) opening).session()));
        } catch (BackendError e) {
            return unopened(ClusterGate.failed(e, ClusterGate.Stage.PREFLIGHT));
        }
    }

    /** The kinds an attempt can end in before a cluster is open; anything else is a defect, not a pass. */
    private static ClusterOpening unopened(ScenarioOutcome outcome) {
        if (outcome instanceof ScenarioOutcome.Unsupported unsupported) {
            return new ClusterOpening.Unsupported(unsupported.missing(), unsupported.stage(), unsupported.detail());
        }
        if (outcome instanceof ScenarioOutcome.Inapplicable inapplicable) {
            return new ClusterOpening.Inapplicable(inapplicable.detail(), inapplicable.evidence());
        }
        if (outcome instanceof ScenarioOutcome.Cancelled cancelled) {
            return new ClusterOpening.Cancelled(cancelled.detail());
        }
        if (outcome instanceof ScenarioOutcome.InfrastructureError error) {
            return new ClusterOpening.InfrastructureError(error.detail());
        }
        return new ClusterOpening.InfrastructureError(
                "opening a cluster ended in " + outcome.getClass().getSimpleName() + ", which is not a way to end it: " + outcome);
    }

    /** The caller's view of a started session: its ports and what was fixed at open, nothing more. */
    private static final class OpenHandle implements ClusterHandle {

        private final ClusterSession session;
        private final AtomicBoolean closed = new AtomicBoolean();

        OpenHandle(ClusterSession session) {
            this.session = session;
        }

        private ClusterSession open() {
            if (closed.get()) {
                throw new BackendError.Closed("the cluster " + session.id() + " is closed");
            }
            return session;
        }

        @Override
        public ClusterSessionId id() {
            return session.id();
        }

        @Override
        public BootstrapEndpoints bootstrapEndpoints() {
            return session.bootstrapEndpoints();
        }

        @Override
        public BackendCapabilities capabilities() {
            return session.runtimeCapabilities();
        }

        @Override
        public Optional<ClusterCompatibility> compatibility() {
            return session.effectiveCompatibility();
        }

        @Override
        public FaultInjectionPort faults() {
            return open().faults();
        }

        @Override
        public ClusterMutationPort mutations() {
            return open().mutations();
        }

        @Override
        public ClusterObservationPort observations() {
            return open().observations();
        }

        @Override
        public void close() {
            if (closed.compareAndSet(false, true)) {
                session.close();
            }
        }
    }
}
