// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.service;

import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Flow;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import studio.goodlabs.kafka.kestrel.application.port.in.AwaitQuery;
import studio.goodlabs.kafka.kestrel.application.port.in.Awaited;
import studio.goodlabs.kafka.kestrel.application.port.in.ClusterEvents;
import studio.goodlabs.kafka.kestrel.application.port.in.ClusterHandle;
import studio.goodlabs.kafka.kestrel.application.port.in.ClusterSpi;
import studio.goodlabs.kafka.kestrel.application.port.in.FinishedTrace;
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
import studio.goodlabs.kafka.kestrel.application.port.out.StateInspectionPort;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.domain.capability.BackendCapabilities;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.cluster.BootstrapEndpoints;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutationResult;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterRequest;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSessionId;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClusterCompatibility;
import studio.goodlabs.kafka.kestrel.domain.event.EventTrace;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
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

    /** How long {@code finish()} waits for the trace to complete once the session is released (ADR-0012's default). */
    public static final Duration DEFAULT_FINISH_DRAIN = StepScenarioRunner.DEFAULT_DRAIN_TIMEOUT;

    private final ClusterBackend backend;
    private final CompatibilityGate compatibility;
    private final ClusterGate gate = new ClusterGate();
    private final Duration finishDrain;
    private final TimeSource time;

    public ClusterOpeningService(ClusterBackend backend, CompatibilityRegistry registry) {
        this(backend, registry, DEFAULT_FINISH_DRAIN);
    }

    /** @param finishDrain how long a handle's {@code finish()} waits for its trace to complete after the release */
    public ClusterOpeningService(ClusterBackend backend, CompatibilityRegistry registry, Duration finishDrain) {
        this(backend, registry, finishDrain, TimeSource.system());
    }

    /** {@code time} is the time of every handle this service opens: awaits, the finish drain and the fault waits measure against it. */
    public ClusterOpeningService(ClusterBackend backend, CompatibilityRegistry registry, Duration finishDrain, TimeSource time) {
        this.time = Objects.requireNonNull(time, "time");
        this.backend = Objects.requireNonNull(backend, "backend");
        this.compatibility = new CompatibilityGate(Objects.requireNonNull(registry, "registry"));
        this.finishDrain = Objects.requireNonNull(finishDrain, "finishDrain");
        if (finishDrain.isZero() || finishDrain.isNegative()) {
            throw new IllegalArgumentException("finishDrain must be positive: " + finishDrain);
        }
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
            return new ClusterOpening.Opened(OpenHandle.of(((ClusterGate.Opening.Ready) opening).session(), finishDrain, time));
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

        private static final int BATCH = 128;

        private final ClusterSession session;
        private final ClusterSessionId id;
        private final BootstrapEndpoints endpoints;
        private final Optional<BootstrapEndpoints> witnessEndpoints;
        private final Optional<BootstrapEndpoints> controllerEndpoints;
        private final BackendCapabilities capabilities;
        private final Optional<ClusterCompatibility> compatibility;
        private final SessionFaultLifecycle lifecycle;
        private final UnresolvedMutations unresolved = new UnresolvedMutations();
        private final ClusterMutationPort guardedMutations = new ClusterMutationPort() {
            @Override
            public void execute(ClusterMutation mutation) {
                guarded(mutation, () -> {
                    open().mutations().execute(mutation);
                    return null;
                });
            }

            @Override
            public ClusterMutationResult executeWithResult(ClusterMutation mutation) {
                // Refused before the boundary is reserved and before anything is sent: a session that does not advertise
                // the result of this kind changes nothing and records no conflict.
                CapabilityId needed = new CapabilityId("cluster.mutation.result." + mutation.kind());
                if (!capabilities.supports(needed)) {
                    throw new BackendError.CapabilityMissing(Set.of(needed),
                            "this session does not report the established effect of a " + mutation.kind() + " mutation");
                }
                return guarded(mutation, () -> {
                    ClusterMutationResult result;
                    try {
                        result = open().mutations().executeWithResult(mutation);
                    } catch (BackendError known) {
                        throw known;
                    } catch (RuntimeException defect) {
                        // Past the capability check the mutation may have been sent: whatever escapes the backend that is not
                        // a typed error leaves the effect unknown, which the guard records, never a boundary released clean.
                        throw new BackendError.Unresolved("executing mutation " + mutation.kind(),
                                BackendError.Unresolved.Cause.BACKEND_REPORTED, "the backend failed while reporting the effect: " + defect, defect);
                    }
                    if (result == null || !result.kind().equals(mutation.kind())) {
                        // The effect was acknowledged but its report is unusable: unknown (recorded by the guard), not a success.
                        throw new BackendError.Unresolved("executing mutation " + mutation.kind(),
                                BackendError.Unresolved.Cause.BACKEND_REPORTED, "the backend returned no result of this kind", null);
                    }
                    return result;
                });
            }

            /** The one guard of every mutation (#160), whether or not it asks for a result. */
            private <T> T guarded(ClusterMutation mutation, java.util.function.Supplier<T> action) {
                beginMutation();
                try {
                    String boundary = unresolved.reserve(mutation);
                    BackendError.Unresolved effectUnknown = null;
                    try {
                        return action.get();
                    } catch (BackendError.Unresolved e) {
                        effectUnknown = e;
                        throw e;
                    } finally {
                        // Recorded and released in one step, on every exit path, so no conflicting mutation can slip
                        // between the end of this call and the record of its unknown effect.
                        unresolved.release(boundary, effectUnknown);
                    }
                } finally {
                    endMutation();
                }
            }
        };
        /** Guards {@code inFlight} and {@code closing}: a close waits for mutations in flight and refuses new ones (ADR-0014 P3). */
        private final Object mutationLock = new Object();
        private int inFlight;
        private boolean closing;
        private final Duration finishDrain;
        private final Object finishLock = new Object();
        /** The recorded result of {@code finish()}; guarded by {@code finishLock}. */
        private FinishedTrace finished;
        private final ClusterEvents events = this::awaitEvent;
        private volatile boolean closed;

        private final TimeSource time;

        private OpenHandle(ClusterSession session, Duration finishDrain, TimeSource time) {
            this.time = time;
            this.finishDrain = finishDrain;
            this.session = session;
            this.id = session.id();
            this.endpoints = session.bootstrapEndpoints();
            this.witnessEndpoints = session.witnessEndpoints();
            this.controllerEndpoints = session.controllerEndpoints();
            this.capabilities = session.runtimeCapabilities();
            this.compatibility = session.effectiveCompatibility();
            this.lifecycle = new SessionFaultLifecycle(session, Duration.ofSeconds(10), time);
        }

        /** A session that cannot be read as it opens is released, never left with nobody to close it. */
        static OpenHandle of(ClusterSession session, Duration finishDrain, TimeSource time) {
            try {
                return new OpenHandle(session, finishDrain, time);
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
        public Optional<BootstrapEndpoints> witnessEndpoints() {
            return witnessEndpoints;
        }

        @Override
        public Optional<BootstrapEndpoints> controllerEndpoints() {
            return controllerEndpoints;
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
        public FaultLifecycle faults() {
            // The accessor of a port throws Closed once the session is gone, whoever closed it (this handle, or the registry that owns
            // the session): asking the session for its port is the liveness check, and its answer is not used.
            open().faults();
            return lifecycle;
        }

        /** The session's raw ports: explicit, untracked, and refused once the handle is closed. */
        private final ClusterSpi spi = new ClusterSpi() {
            @Override
            public FaultInjectionPort rawFaults() {
                return open().faults();
            }

            @Override
            public ClusterSession session() {
                return open();
            }
        };

        @Override
        public ClusterSpi spi() {
            open();
            return spi;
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

        @Override
        public StateInspectionPort state() {
            return open().state();
        }


        @Override
        public ClusterEvents events() {
            open();
            return events;
        }

        /** The canonical await (ADR-0014 P1): a subscription from the position, a filter, a bound, on the caller's thread. */
        private Awaited awaitEvent(AwaitQuery query, Duration bound) {
            Objects.requireNonNull(query, "query");
            Objects.requireNonNull(bound, "bound");
            if (bound.isZero() || bound.isNegative()) {
                throw new IllegalArgumentException("an await needs a positive bound: " + bound);
            }
            ClusterSession live = open();
            long limit;
            try {
                limit = Math.addExact(time.nanoTime(), bound.toNanos());
            } catch (ArithmeticException tooLong) {
                limit = Long.MAX_VALUE;
            }
            AwaitSubscriber waiter = new AwaitSubscriber(query, time);
            live.observations().events(query.from()).subscribe(waiter);
            try {
                return waiter.awaitResult(limit);
            } finally {
                waiter.cancel();
            }
        }

        /** One await's subscription: reads from the position until a match, a failure, the end of the stream or the bound. */
        private static final class AwaitSubscriber implements Flow.Subscriber<ScenarioEvent> {
            private final AwaitQuery query;
            private final TimeSource time;
            private final ReentrantLock lock = new ReentrantLock();
            private final Condition changed = lock.newCondition();
            private Flow.Subscription subscription;
            private long expected;
            private int consumed;
            private ScenarioEvent matched;
            private Throwable failure;
            private boolean completed;

            AwaitSubscriber(AwaitQuery query, TimeSource time) {
                this.query = query;
                this.time = time;
                this.expected = query.from() instanceof ReplayPosition.From from ? from.sequence() : -1;
            }

            @Override
            public void onSubscribe(Flow.Subscription s) {
                lock.lock();
                try {
                    subscription = s;
                } finally {
                    lock.unlock();
                }
                s.request(BATCH);
            }

            @Override
            public void onNext(ScenarioEvent event) {
                boolean more = false;
                lock.lock();
                try {
                    if (matched != null || failure != null || completed) {
                        return;
                    }
                    if (expected != -1 && event.sequence() != expected) {
                        failure = new BackendError.ObservationLost(expected, event.sequence());
                    } else {
                        expected = event.sequence() + 1;
                        if (query.match().matches(event)) {
                            matched = event;
                        } else {
                            more = ++consumed % (BATCH / 2) == 0;
                        }
                    }
                    changed.signalAll();
                } finally {
                    lock.unlock();
                }
                if (more) {
                    subscription.request(BATCH / 2);
                }
            }

            @Override
            public void onError(Throwable error) {
                lock.lock();
                try {
                    if (failure == null) {
                        failure = error;
                    }
                    changed.signalAll();
                } finally {
                    lock.unlock();
                }
            }

            @Override
            public void onComplete() {
                lock.lock();
                try {
                    completed = true;
                    changed.signalAll();
                } finally {
                    lock.unlock();
                }
            }

            void cancel() {
                Flow.Subscription s;
                lock.lock();
                try {
                    s = subscription;
                } finally {
                    lock.unlock();
                }
                if (s != null) {
                    s.cancel();
                }
            }

            /** The position after the last event looked at: where a later wait resumes. Lock held. */
            private ReplayPosition position() {
                return expected == -1 ? query.from() : ReplayPosition.from(expected);
            }

            Awaited awaitResult(long limit) {
                lock.lock();
                try {
                    while (true) {
                        if (matched != null) {
                            return new Awaited.Matched(matched, ReplayPosition.from(matched.sequence()));
                        }
                        if (failure != null) {
                            if (failure instanceof BackendError.ObservationLost lost) {
                                return new Awaited.Lost(lost);
                            }
                            if (failure instanceof BackendError error) {
                                throw error;
                            }
                            throw new BackendError.TransportFailure("the observation stream failed: " + failure, failure);
                        }
                        if (completed) {
                            return new Awaited.Closed(position());
                        }
                        long remaining = limit - time.nanoTime();
                        if (remaining <= 0) {
                            return new Awaited.TimedOut(position());
                        }
                        try {
                            time.awaitUntil(lock, changed, limit);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new BackendError.Cancelled("the await was interrupted");
                        }
                    }
                } finally {
                    lock.unlock();
                }
            }
        }

        /**
         * The trace finisher (ADR-0014 P2). The recording subscription from sequence 1 exists <em>before</em> the
         * release, so closing first (which is what lets the stream complete) never leaves nothing to drain; nothing
         * is drained before the session is released. A release that fails leaves the handle open and records
         * nothing. One-shot: the recorded result is returned again and nothing is closed twice.
         */
        @Override
        public FinishedTrace finish() {
            synchronized (finishLock) {
                if (finished != null) {
                    return finished;
                }
                if (closed) {
                    finished = new FinishedTrace.Incomplete(FinishedTrace.Reason.CLOSED_BEFORE_FINISH, List.of());
                    return finished;
                }
                ObservedTrace.Signal signal = new ObservedTrace.Signal(new ReentrantLock(), time);
                ObservedTrace trace = ObservedTrace.subscribe(session, signal);
                try {
                    close();
                } catch (RuntimeException | Error e) {
                    trace.cancel();
                    throw e;
                }
                try {
                    finished = drain(trace, signal);
                } finally {
                    trace.cancel();
                }
                return finished;
            }
        }

        private FinishedTrace drain(ObservedTrace trace, ObservedTrace.Signal signal) {
            long limit;
            try {
                limit = Math.addExact(time.nanoTime(), finishDrain.toNanos());
            } catch (ArithmeticException tooLong) {
                limit = Long.MAX_VALUE;
            }
            signal.lock.lock();
            try {
                while (trace.failure().isEmpty() && !trace.isComplete()) {
                    long remaining = limit - time.nanoTime();
                    if (remaining <= 0) {
                        return new FinishedTrace.Incomplete(FinishedTrace.Reason.NO_COMPLETION, trace.events());
                    }
                    try {
                        signal.awaitUntil(limit);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return new FinishedTrace.Incomplete(FinishedTrace.Reason.CANCELLED, trace.events());
                    }
                }
                if (trace.failure().isPresent()) {
                    Throwable failure = trace.failure().get();
                    FinishedTrace.Reason reason = failure instanceof BackendError.ObservationLost
                            ? FinishedTrace.Reason.LOST
                            : trace.isGap() ? FinishedTrace.Reason.GAP : FinishedTrace.Reason.INFRASTRUCTURE;
                    return new FinishedTrace.Incomplete(reason, trace.events());
                }
                try {
                    return new FinishedTrace.Complete(EventTrace.completed(trace.events()));
                } catch (IllegalArgumentException inconsistent) {
                    // Gap-free but not a coherent trace: never presented as complete.
                    return new FinishedTrace.Incomplete(FinishedTrace.Reason.INFRASTRUCTURE, trace.events());
                }
            } finally {
                signal.lock.unlock();
            }
        }

        private void beginMutation() {
            synchronized (mutationLock) {
                if (closing || closed) {
                    throw new BackendError.Closed("the cluster " + id + " is closed");
                }
                inFlight++;
            }
        }

        private void endMutation() {
            synchronized (mutationLock) {
                inFlight--;
                mutationLock.notifyAll();
            }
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
            synchronized (mutationLock) {
                // From here a new mutation fails Closed, and the release waits for the ones in flight: a racing mutation
                // either completes before the release or never starts, and never reaches a released session.
                closing = true;
                while (inFlight > 0) {
                    try {
                        mutationLock.wait();
                    } catch (InterruptedException e) {
                        closing = false;
                        Thread.currentThread().interrupt();
                        throw new BackendError.Cancelled("the close was interrupted while a mutation was in flight");
                    }
                }
            }
            try {
                lifecycle.disarmAll();
                session.close();
                closed = true;
            } finally {
                if (!closed) {
                    // A release that failed leaves the cluster possibly alive and the handle open: mutations resume.
                    synchronized (mutationLock) {
                        closing = false;
                    }
                }
            }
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
            if (mutation instanceof ClusterMutation.AdvanceLogStart advance) {
                return "topic " + advance.partition().topic();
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
