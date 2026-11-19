package studio.goodlabs.kafka.kestrel.application.service;

import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import studio.goodlabs.kafka.kestrel.application.port.in.ClusterHandle;
import studio.goodlabs.kafka.kestrel.application.port.in.FaultLifecycle;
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
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation;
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
            return new ClusterOpening.Opened(OpenHandle.of(((ClusterGate.Opening.Ready) opening).session()));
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

    /**
     * The caller's view of a started session: its ports, and what was fixed when it opened,
     * captured then because a backend's session need not answer once it is closed.
     */
    private static final class OpenHandle implements ClusterHandle {

        private final ClusterSession session;
        private final ClusterSessionId id;
        private final BootstrapEndpoints endpoints;
        private final BackendCapabilities capabilities;
        private final Optional<ClusterCompatibility> compatibility;
        private final SessionFaultLifecycle lifecycle;
        private final UnresolvedMutations unresolved = new UnresolvedMutations();
        private final ClusterMutationPort guardedMutations = mutation -> {
            String boundary = unresolved.reserve(mutation);
            BackendError.Unresolved effectUnknown = null;
            try {
                open().mutations().execute(mutation);
            } catch (BackendError.Unresolved e) {
                effectUnknown = e;
                throw e;
            } finally {
                // Recorded and released in one step, on every exit path, so no conflicting mutation can slip
                // between the end of this call and the record of its unknown effect.
                unresolved.release(boundary, effectUnknown);
            }
        };
        private volatile boolean closed;

        private OpenHandle(ClusterSession session) {
            this.session = session;
            this.id = session.id();
            this.endpoints = session.bootstrapEndpoints();
            this.capabilities = session.runtimeCapabilities();
            this.compatibility = session.effectiveCompatibility();
            this.lifecycle = new SessionFaultLifecycle(session);
        }

        /** A session that cannot be read as it opens is released, never left with nobody to close it. */
        static OpenHandle of(ClusterSession session) {
            try {
                return new OpenHandle(session);
            } catch (RuntimeException | Error e) {
                try {
                    session.close();
                } catch (RuntimeException suppressed) {
                    e.addSuppressed(suppressed);
                }
                throw e;
            }
        }

        private ClusterSession open() {
            if (closed) {
                throw new BackendError.Closed("the cluster " + id + " is closed");
            }
            return session;
        }

        @Override
        public ClusterSessionId id() {
            return id;
        }

        @Override
        public BootstrapEndpoints bootstrapEndpoints() {
            return endpoints;
        }

        @Override
        public BackendCapabilities capabilities() {
            return capabilities;
        }

        @Override
        public Optional<ClusterCompatibility> compatibility() {
            return compatibility;
        }

        @Override
        public FaultInjectionPort faults() {
            return open().faults();
        }

        @Override
        public FaultLifecycle faultLifecycle() {
            open();
            return lifecycle;
        }

        /**
         * The session's mutations, with one guard (#160): after a mutation whose effect is unknown
         * ({@code BackendError.Unresolved}), a mutation on the same boundary is refused here, before it is
         * sent, until the session ends. Java has no operation to reconcile with, so the guard cannot lift
         * itself; a caller that needs to continue opens a new cluster.
         */
        @Override
        public ClusterMutationPort mutations() {
            open();
            return guardedMutations;
        }

        @Override
        public ClusterObservationPort observations() {
            return open().observations();
        }

        /**
         * Closed only once the backend confirmed the release: a close that fails (a timeout, a lost
         * connection) leaves the session possibly alive, so the caller must be able to try again.
         * Concurrent closes are serialised, so one session is never released by two callers at once.
         */
        @Override
        public synchronized void close() {
            if (closed) {
                return;
            }
            lifecycle.disarmAll();
            session.close();
            closed = true;
        }
    }

    /**
     * What a handle remembers about mutations whose effect is unknown. A second change on top of an unknown one
     * would make the state of the boundary unknowable, so the handle refuses it before it is sent. The
     * boundary is the thing a mutation changes: a topic (its creation, deletion, growth and leader moves),
     * or the set of brokers. A mutation of a kind this class does not know is the whole cluster, so a new kind
     * is guarded by default and never slips past.
     */
    private static final class UnresolvedMutations {

        private static final String CLUSTER = "the cluster";

        private final java.util.Map<String, BackendError.Unresolved> byBoundary = new java.util.LinkedHashMap<>();

        static String boundaryOf(ClusterMutation mutation) {
            if (mutation instanceof ClusterMutation.CreateTopic create) {
                return "topic " + create.topic().name();
            }
            if (mutation instanceof ClusterMutation.DeleteTopic delete) {
                return "topic " + delete.topic();
            }
            if (mutation instanceof ClusterMutation.ExpandPartitions expand) {
                return "topic " + expand.topic();
            }
            if (mutation instanceof ClusterMutation.MoveLeader move) {
                return "topic " + move.partition().topic();
            }
            if (mutation instanceof ClusterMutation.AddBroker || mutation instanceof ClusterMutation.RemoveBroker) {
                return "the brokers";
            }
            return CLUSTER;
        }

        /** Boundaries with a mutation in flight: reserved from before it is sent until its outcome is recorded. */
        private final java.util.Set<String> inFlight = new java.util.HashSet<>();

        private static boolean conflicts(String a, String b) {
            // The whole cluster conflicts with everything.
            return a.equals(b) || CLUSTER.equals(a) || CLUSTER.equals(b);
        }

        /**
         * Checks and reserves the boundary of {@code mutation} in one step, so two threads can never both pass
         * the check. A conflicting mutation is refused, never made to wait: while another is in flight on the
         * boundary its outcome is not yet known (it may end unresolved), and a wait would hold the caller on a
         * backend call this class does not bound. The refusal changes nothing and the caller may retry; the
         * lock guards this state only and is never held across the backend call.
         */
        synchronized String reserve(ClusterMutation mutation) {
            String boundary = boundaryOf(mutation);
            for (java.util.Map.Entry<String, BackendError.Unresolved> entry : byBoundary.entrySet()) {
                if (conflicts(boundary, entry.getKey())) {
                    BackendError.Unresolved earlier = entry.getValue();
                    throw new IllegalStateException("refused before it was sent: " + mutation.kind() + " changes " + boundary
                            + ", where an earlier mutation is unresolved (" + earlier.operation()
                            + "), and a second change on top of an unknown one would make the state unknowable. "
                            + "Check the trace for what happened; the guard lasts until this cluster is closed.", earlier);
                }
            }
            for (String busy : inFlight) {
                if (conflicts(boundary, busy)) {
                    throw new IllegalStateException("refused before it was sent: " + mutation.kind() + " changes " + boundary
                            + ", where another mutation is in flight (" + busy + "); its outcome is not known yet, "
                            + "so a second change on top of it is not sent. Nothing changed; try again once it has returned.");
                }
            }
            inFlight.add(boundary);
            return boundary;
        }

        /** Records an unknown effect, if any, and releases the reservation, together. */
        synchronized void release(String boundary, BackendError.Unresolved effectUnknown) {
            if (effectUnknown != null) {
                byBoundary.putIfAbsent(boundary, effectUnknown);
            }
            inFlight.remove(boundary);
        }
    }
}
