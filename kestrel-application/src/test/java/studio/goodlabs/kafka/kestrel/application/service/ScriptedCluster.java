// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.service;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.LongFunction;
import studio.goodlabs.kafka.kestrel.application.port.out.ArmedRule;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterBackend;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterMutationPort;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterObservationPort;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.FaultInjectionPort;
import studio.goodlabs.kafka.kestrel.application.port.out.PreflightResult;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.application.port.out.StateInspectionPort;
import studio.goodlabs.kafka.kestrel.domain.capability.BackendCapabilities;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.capability.ObservationCapabilities;
import studio.goodlabs.kafka.kestrel.domain.cluster.BootstrapEndpoints;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSessionId;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.event.ConnectionId;
import studio.goodlabs.kafka.kestrel.domain.event.EventId;
import studio.goodlabs.kafka.kestrel.domain.event.HoldCause;
import studio.goodlabs.kafka.kestrel.domain.event.HoldId;
import studio.goodlabs.kafka.kestrel.domain.event.HoldOutcome;
import studio.goodlabs.kafka.kestrel.domain.event.HoldState;
import studio.goodlabs.kafka.kestrel.domain.event.RequestId;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleAction;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode;
import studio.goodlabs.kafka.kestrel.domain.state.StateRequest;
import studio.goodlabs.kafka.kestrel.domain.state.StateSnapshot;

/**
 * A backend that does what the runner needs and nothing more: it matches rules against the requests
 * a test sends it, records events with a gap-free sequence, and delivers them to subscribers from
 * another thread, a little late, as a backend behind a control protocol would. Deliberate defects
 * (a gap, a lost event, a stream that never completes) are switches, so each rule the runner
 * enforces can be shown to bite. A double for the runner's tests, not a simulator.
 */
final class ScriptedCluster implements ClusterBackend {
        /** A test double or stub states no implementation version: unknown, explicitly. */
        @Override public java.util.Optional<String> implementationVersion() { return java.util.Optional.empty(); }


    static final Set<CapabilityId> EVERYTHING = Set.of(
            CoreCapabilities.FAULT_ARMING,
            CoreCapabilities.OBSERVATION,
            CoreCapabilities.CLUSTER_MUTATION,
            new CapabilityId("cluster.mutation.move-leader"),
            ObservationCapabilities.RULE_ARMED,
            ObservationCapabilities.REQUEST_OBSERVED,
            ObservationCapabilities.RULE_MATCHED,
            ObservationCapabilities.FAULT_APPLIED,
            new CapabilityId("fault.observe.api-0"),
            new CapabilityId("fault.before-apply.error.api-0.code-10"),
            new CapabilityId("fault.before-apply.disconnect.api-0"));

    /** What the double can do about holds: everything above, the hold cells of Produce, their events and the connection. */
    static final Set<CapabilityId> WITH_HOLDS;

    static {
        Set<CapabilityId> all = new java.util.HashSet<>(EVERYTHING);
        all.add(new CapabilityId("fault.before-apply.hold.api-0.signal"));
        all.add(new CapabilityId("fault.before-send.withhold.api-0.signal"));
        all.add(ObservationCapabilities.REQUEST_HOLD_RESOLVED);
        all.add(ObservationCapabilities.RESPONSE_WITHHELD);
        all.add(ObservationCapabilities.RESPONSE_RELEASED);
        all.add(ObservationCapabilities.REQUEST_CONNECTION);
        all.add(ObservationCapabilities.CONNECTION_CLOSED);
        WITH_HOLDS = Set.copyOf(all);
    }

    private static final ConnectionId CONNECTION = new ConnectionId("conn-1");

    /** Deliver this many events, then fail the subscription with ObservationLost. 0 means never. */
    volatile int loseAfter;
    /** Skip a sequence number at this event (1-based). 0 means never. */
    volatile int gapAt;
    /** Never complete a subscription after the session closed. */
    volatile boolean neverComplete;
    /** A hold is resolved (a release returns its outcome) but its resolution is never recorded: a backend that breaks the record. */
    volatile boolean skipResolution;
    /** Acknowledge arming without a replay cursor. */
    volatile boolean noCursor;
    /**
     * The time this backend's latencies and event stamps are measured against. The default is the system's; a test of temporal
     * behaviour gives it a time it controls ({@link #useTime}), so a latency is a point on that time and not a sleep.
     */
    private volatile studio.goodlabs.kafka.kestrel.application.service.TimeSource time =
            studio.goodlabs.kafka.kestrel.application.service.TimeSource.system();

    private volatile java.time.Clock clock = java.time.Clock.systemUTC();

    void useTime(studio.goodlabs.kafka.kestrel.determinism.ManualTimeSource source) {
        this.time = source;
        this.clock = source.clock();
    }

    /**
     * Puts this backend on a time a test controls and removes its default delivery lag (a model of a network, which a test that
     * wants lag asks for explicitly). Returns this, for a field initialiser.
     */
    ScriptedCluster onTime(studio.goodlabs.kafka.kestrel.determinism.ManualTimeSource source) {
        useTime(source);
        deliveryLagMillis = 0;
        return this;
    }

    /** Waits {@code millis} of this backend's time: real on the system's time, a point on the clock a test controls otherwise. */
    private void pause(long millis) throws InterruptedException {
        if (millis <= 0) {
            return;
        }
        Object monitor = new Object();
        synchronized (monitor) {
            long limit = time.nanoTime() + TimeUnit.MILLISECONDS.toNanos(millis);
            long left;
            while ((left = limit - time.nanoTime()) > 0) {
                time.waitUntil(monitor, limit);
            }
        }
    }

    /**
     * A subscription is handed the history recorded so far by the call that subscribes, before that call returns, and only what is
     * recorded later is delivered from another thread. A subscriber that then waits has already seen the past, so no delivery can
     * wake it while a test measures the wait.
     */
    volatile boolean replayInline;
    /** A session starts with delivery held back (see {@link Session#holdDelivery}): a backend whose events reach nobody until released. */
    volatile boolean holdDeliveryAtStart;
    /** Milliseconds between deliveries, to model the lag of a networked backend. */
    volatile int deliveryLagMillis = 1;
    /** How long a standalone mutation takes, to model a slow backend call. */
    volatile int mutationMillis;
    /** A matched rule whose action is not observe records RuleMatched but never executes: no FaultApplied. */
    volatile boolean skipApply;
    /** Like the real backend: only the first matching acting rule of a request executes (ADR-0015 defers composition). */
    volatile boolean applyOnlyFirstPerRequest;
    /** Arming the rule with this id fails with a transport failure. */
    volatile String failArmOf;
    /** What the failing arm throws instead of a transport failure (for example an unresolved call). */
    volatile BackendError failArmWith;
    /**
     * The rule with this id is installed (recorded and active) and then the arm fails with a transport failure
     * before it is acknowledged: the effect-unknown case, where the caller cannot tell whether the rule is active.
     */
    volatile String installThenFailArmOf;
    /** Disarming any rule fails with a transport failure. */
    volatile boolean failDisarm;
    /** When set, a disarm blocks (uninterruptibly) until the gate opens: a backend call that does not return. */
    volatile java.util.concurrent.CountDownLatch disarmGate;
    /** Optional explicit stimulus at entry to disarm, before it waits or changes state. */
    volatile java.util.function.Consumer<RuleId> onDisarm;
    /** Closing the session fails with a transport failure and leaves it open. */
    volatile boolean failClose;
    /** Subscribing to the event stream fails with a runtime exception, before anything is delivered. */
    volatile boolean failSubscribe;
    /**
     * How long a backend takes to establish an observation subscription (the sidecar's registers it on its own thread): until then
     * {@code onSubscribe} has not been called, and a subscription that reaches a session that has closed meanwhile is answered
     * {@code NotFound}, as the real sidecar answers it.
     */
    volatile int subscribeLatencyMillis;
    /** Counted down when an arm reaches the backend, so a test knows it is in flight. */
    volatile java.util.concurrent.CountDownLatch armEntered;
    /** When set, an arm blocks (uninterruptibly) in the backend, before the rule is armed, until the gate opens. */
    /** Whether the cluster stamps the arming generation on the rule-bound events it records (observation.field.rule.arming). */
    volatile boolean stampArmings;
    volatile java.util.concurrent.CountDownLatch armGate;
    /** When set, a release signals releaseEntered and blocks on releaseGate before it looks at any hold: a release in flight. */
    volatile java.util.concurrent.CountDownLatch releaseGate;
    volatile java.util.concurrent.CountDownLatch releaseEntered;
    /** Acknowledge every arm as another rule id, as a backend that contradicts itself would. */
    volatile String acknowledgeAs;
    /** How the session answers a state read; null leaves state inspection unscripted (the port refuses). */
    volatile java.util.function.Function<StateRequest, StateSnapshot> stateScript;
    /** Set when a state read reached the session after it had closed. */
    volatile boolean stateReadAfterClose;
    /** A CloseBrokerConnections mutation drops the connection a hold is bound to, discarding what it holds (a backend that honours it). */
    volatile boolean closingBrokerConnectionsLosesTheConnection;
    /** What the backend claims became of the write of a response it released (a response retained across a peer close). */
    volatile java.util.Optional<studio.goodlabs.kafka.kestrel.domain.event.ResponseDelivery> releasedResponseDelivery = java.util.Optional.empty();
    /** Subscriptions to the event stream that have not been cancelled or completed. */
    final AtomicInteger liveSubscriptions = new AtomicInteger();

    private final Set<CapabilityId> advertised;
    final List<Session> sessions = new ArrayList<>();
    final AtomicInteger closes = new AtomicInteger();

    ScriptedCluster() {
        this(EVERYTHING);
    }

    ScriptedCluster(Set<CapabilityId> advertised) {
        this.advertised = Set.copyOf(advertised);
    }

    @Override
    public BackendCapabilities capabilities() {
        return new BackendCapabilities(advertised);
    }

    @Override
    public PreflightResult preflight(ClusterSpecification spec, Set<CapabilityRequirement> required) {
        Set<CapabilityId> missing = capabilities().missing(required);
        return missing.isEmpty() ? new PreflightResult.Supported() : new PreflightResult.Unsupported(missing, "missing " + missing);
    }

    @Override
    public ClusterSession start(ClusterSpecification spec) {
        synchronized (this) {
            Session session = new Session("scripted-" + (sessions.size() + 1));
            sessions.add(session);
            notifyAll();
            return session;
        }
    }

    /**
     * Returns once the most recently started session has been asked to do {@code operation} (see {@link Session#operations}),
     * waiting for the session to start first. The wait is woken by the recording of the operation, not polled; the real-time bound
     * is a watchdog that fails the test instead of hanging it and says nothing about behaviour.
     */
    void awaitOperation(String operation) throws InterruptedException {
        long limit = System.nanoTime() + WATCHDOG_NANOS;
        synchronized (this) {
            while (sessions.isEmpty()) {
                long left = limit - System.nanoTime();
                if (left <= 0) {
                    throw new AssertionError("no session was started, so the cluster was never asked to " + operation);
                }
                TimeUnit.NANOSECONDS.timedWait(this, left);
            }
        }
        only().awaitOperation(operation, limit);
    }

    private static final long WATCHDOG_NANOS = TimeUnit.SECONDS.toNanos(30);

    /** The most recently started session (tests run one scenario per cluster, or read the last of several). */
    Session only() {
        return sessions.get(sessions.size() - 1);
    }

    final class Session implements ClusterSession {
        private final ClusterSessionId id;
        private final Object lock = new Object();
        private final List<ScenarioEvent> log = new ArrayList<>();
        private final List<FaultRule> rules = new ArrayList<>();
        /** The connection rules armed now, with the RuleArmed event of each (what a refusal is caused by). */
        private final Map<RuleId, EventId> connectionRules = new java.util.LinkedHashMap<>();
        private final Map<RuleId, Integer> counts = new HashMap<>();
        /** The latest arming of each rule id: a hold belongs to the arming that made it. */
        private final Map<RuleId, Integer> armings = new HashMap<>();
        private final List<String> operations = new ArrayList<>();
        private long nextSequence = 1;
        private int requests;
        private int holdsMade;
        private final List<Held> held = new ArrayList<>();
        private boolean closed;
        /** While set, nothing is delivered to a subscriber: the events are recorded, and reach it when a test releases them. */
        private boolean deliveryHeld;
        private List<String> operationsAtClose = List.of();

        private final List<Subscription> subscriptions = new ArrayList<>();

        /**
         * Returns once every subscription of this session has been handed every event recorded for it, and its subscriber has
         * returned from each (or the subscription ended). A test that lets time pass to prove that a wait saw nothing calls this
         * first, so the wait has looked at everything there was to look at; it is woken by each delivery, not polled.
         */
        void awaitQuiescent() throws InterruptedException {
            long limit = System.nanoTime() + WATCHDOG_NANOS;
            synchronized (lock) {
                while (subscriptions.stream().anyMatch(Subscription::pending)) {
                    long left = limit - System.nanoTime();
                    if (left <= 0) {
                        throw new AssertionError("a subscription still had events to deliver");
                    }
                    TimeUnit.NANOSECONDS.timedWait(lock, left);
                }
            }
        }

        /** Holds back delivery to every subscriber, so a test knows exactly what a subscriber has not yet seen. */
        void holdDelivery() {
            synchronized (lock) {
                deliveryHeld = true;
            }
        }

        void releaseDelivery() {
            synchronized (lock) {
                deliveryHeld = false;
                lock.notifyAll();
            }
        }

        Session(String id) {
            this.id = new ClusterSessionId(id);
            this.deliveryHeld = holdDeliveryAtStart;
        }

        /** The order the runner called the cluster in: "arm:<rule>", "mutate:<kind>", "request", "disarm:<rule>". */
        List<String> operations() {
            synchronized (lock) {
                return List.copyOf(operations);
            }
        }

        /** Records an operation and wakes whoever waits for one (called with the lock held). */
        private void noteOperation(String operation) {
            operations.add(operation);
            lock.notifyAll();
        }

        void awaitOperation(String operation, long limitNanos) throws InterruptedException {
            synchronized (lock) {
                while (!operations.contains(operation)) {
                    long left = limitNanos - System.nanoTime();
                    if (left <= 0) {
                        throw new AssertionError("the cluster never saw " + operation + "; it saw " + operations);
                    }
                    TimeUnit.NANOSECONDS.timedWait(lock, left);
                }
            }
        }

        private OptionalLong stamp(int arming) {
            return stampArmings ? OptionalLong.of(arming) : OptionalLong.empty();
        }

        /** A request that matched a rule whose action is applied later (the match is recorded, the application is not yet). */
        final class Matched {
            final RuleId rule;
            final RequestId request;
            final EventId matched;
            final int arming;
            final RequestPhase phase;

            Matched(RuleId rule, RequestId request, EventId matched, int arming, RequestPhase phase) {
                this.rule = rule;
                this.request = request;
                this.matched = matched;
                this.arming = arming;
                this.phase = phase;
            }
        }

        /**
         * A request matches the armed hold rule now and its application is delayed: the RuleMatched is recorded, the
         * FaultApplied and the hold are not. The arming of the match is the one armed now.
         */
        Matched matchAndDelayApplication(RuleId rule) {
            synchronized (lock) {
                RequestId request = new RequestId("r" + (++requests));
                int arming = armings.getOrDefault(rule, 0);
                EventId observed = record(seq -> new ScenarioEvent.RequestObserved(
                        eventId(seq), seq, clock.instant(), request, KnownKafkaIds.PRODUCE, (short) 9, 1, List.of(), false,
                        Optional.empty()));
                EventId matched = record(seq -> new ScenarioEvent.RuleMatched(
                        eventId(seq), seq, clock.instant(), rule, request, "t-0", Optional.of(observed), stamp(arming)));
                return new Matched(rule, request, matched, arming, RequestPhase.BEFORE_APPLY);
            }
        }

        /** The delayed application of an earlier match is recorded now, with the arming that matched, and the hold begins. */
        void applyDelayed(Matched match) {
            synchronized (lock) {
                EventId faultApplied = record(seq -> new ScenarioEvent.FaultApplied(
                        eventId(seq), seq, clock.instant(), match.rule, match.request, match.phase, "hold-request",
                        Optional.of(match.matched), stamp(match.arming)));
                held.add(new Held(match.rule, match.request, new HoldId("hold-" + (++holdsMade)), false, faultApplied, match.arming));
            }
        }

        /** The connection rules the cluster still has armed. */
        List<RuleId> armedConnectionRules() {
            synchronized (lock) {
                return List.copyOf(connectionRules.keySet());
            }
        }

        /** A connection was refused by the connection rule: a ConnectionClosed(REFUSED) caused by the rule's arming. */
        void refuseConnection(RuleId rule) {
            synchronized (lock) {
                EventId armed = connectionRules.get(rule);
                if (armed == null) {
                    throw new AssertionError("no connection rule " + rule + " is armed");
                }
                record(seq -> new ScenarioEvent.ConnectionClosed(
                        eventId(seq), seq, clock.instant(), studio.goodlabs.kafka.kestrel.domain.event.ConnectionCloseReason.REFUSED,
                        Optional.empty(), Optional.of(armed)));
            }
        }

        /** The rules the cluster still has armed. */
        List<RuleId> armedRules() {
            synchronized (lock) {
                return rules.stream().map(FaultRule::id).toList();
            }
        }

        /** What had been done to the cluster when it was closed. */
        List<String> operationsAtClose() {
            synchronized (lock) {
                return operationsAtClose;
            }
        }

        /** Whether close was called on this session. */
        boolean isClosed() {
            synchronized (lock) {
                return closed;
            }
        }

        /** One hold: a request held before apply, or a response withheld, with what its resolution is caused by. */
        private final class Held {
            final RuleId rule;
            final RequestId request;
            final HoldId id;
            final boolean response;
            final EventId cause;
            final int arming;
            HoldOutcome outcome;

            Held(RuleId rule, RequestId request, HoldId id, boolean response, EventId cause) {
                this(rule, request, id, response, cause, armings.getOrDefault(rule, 0));
            }

            Held(RuleId rule, RequestId request, HoldId id, boolean response, EventId cause, int arming) {
                this.rule = rule;
                this.request = request;
                this.id = id;
                this.response = response;
                this.cause = cause;
                this.arming = arming;
            }

            /** Resolves once: the first call decides, a later one returns what was decided. Call with the lock held. */
            HoldOutcome resolve(HoldState state, HoldCause why) {
                if (outcome != null) {
                    return outcome;
                }
                java.util.Optional<studio.goodlabs.kafka.kestrel.domain.event.ResponseDelivery> delivery =
                        response && state == HoldState.RELEASED ? releasedResponseDelivery : java.util.Optional.empty();
                outcome = new HoldOutcome(id, request, state, why, delivery);
                if (skipResolution) {
                    return outcome;
                }
                if (response) {
                    record(seq -> new ScenarioEvent.ResponseReleased(
                            eventId(seq), seq, clock.instant(), id, request, state, why, Optional.of(cause), delivery));
                } else {
                    record(seq -> new ScenarioEvent.RequestHoldResolved(
                            eventId(seq), seq, clock.instant(), id, rule, request, CONNECTION, state, why, Optional.of(cause),
                            stamp(arming)));
                }
                return outcome;
            }
        }

        /** The SUT's data-plane connection is lost: every hold still held is discarded. */
        void loseConnection() {
            synchronized (lock) {
                for (Held h : held) {
                    h.resolve(HoldState.DISCARDED, HoldCause.CONNECTION_LOST);
                }
            }
        }

        /** The peer closes the connection its requests came on: recorded as a ConnectionClosed, resolving no hold (a response is retained across it). */
        void peerCloses() {
            synchronized (lock) {
                record(seq -> new ScenarioEvent.ConnectionClosed(
                        eventId(seq), seq, clock.instant(), studio.goodlabs.kafka.kestrel.domain.event.ConnectionCloseReason.PEER,
                        Optional.empty(), Optional.of(CONNECTION), Optional.empty()));
            }
        }

        /** The outcomes of the holds so far, in order, resolved or not (null while held). */
        List<HoldOutcome> holdOutcomes() {
            synchronized (lock) {
                return held.stream().map(h -> h.outcome).toList();
            }
        }

        /**
         * One Kafka request reaches the cluster: it is observed, matched against the armed rules, and
         * faulted if a rule that applies a fault reaches its occurrence. Returns the error answered, if any.
         */
        Optional<KafkaErrorCode> request(KafkaApiKey api, String topic, int partition) {
            synchronized (lock) {
                noteOperation("request");
                RequestId request = new RequestId("r" + (++requests));
                EventId observed = record(seq -> advertised.contains(ObservationCapabilities.REQUEST_CONNECTION)
                        ? new ScenarioEvent.RequestObserved(
                                eventId(seq), seq, clock.instant(), request, api, (short) 9, 1, List.of(), false,
                                Optional.empty(), Optional.empty(), Optional.empty(), java.util.OptionalInt.empty(), false,
                                Optional.of(CONNECTION), Optional.empty())
                        : new ScenarioEvent.RequestObserved(
                                eventId(seq), seq, clock.instant(), request, api, (short) 9, 1, List.of(), false, Optional.empty()));
                Optional<KafkaErrorCode> answered = Optional.empty();
                boolean appliedToThisRequest = false;
                for (FaultRule rule : List.copyOf(rules)) {
                    if (!rule.selector().api().equals(api)
                            || rule.selector().topic().map(t -> !t.equals(topic)).orElse(false)
                            || rule.selector().partition().map(p -> p != partition).orElse(false)) {
                        continue;
                    }
                    int seen = counts.merge(rule.id(), 1, Integer::sum);
                    if (seen != rule.selector().occurrence().nth()) {
                        continue;
                    }
                    EventId matched = record(seq -> new ScenarioEvent.RuleMatched(
                            eventId(seq), seq, clock.instant(), rule.id(), request, topic + "-" + partition, Optional.of(observed),
                            stamp(armings.getOrDefault(rule.id(), 0))));
                    if (!(rule.action() instanceof RuleAction.Observe) && !skipApply
                            && !(applyOnlyFirstPerRequest && appliedToThisRequest)) {
                        appliedToThisRequest = true;
                        EventId faultApplied = record(seq -> new ScenarioEvent.FaultApplied(
                                eventId(seq), seq, clock.instant(), rule.id(), request, rule.phase(), kind(rule.action()), Optional.of(matched),
                                stamp(armings.getOrDefault(rule.id(), 0))));
                        if (rule.action() instanceof RuleAction.HoldRequest) {
                            held.add(new Held(rule.id(), request, new HoldId("hold-" + (++holdsMade)), false, faultApplied));
                        } else if (rule.action() instanceof RuleAction.WithholdResponse) {
                            HoldId hold = new HoldId("hold-" + (++holdsMade));
                            EventId withheld = record(seq -> new ScenarioEvent.ResponseWithheld(
                                    eventId(seq), seq, clock.instant(), hold, rule.id(), request, Optional.of(faultApplied),
                                    stamp(armings.getOrDefault(rule.id(), 0))));
                            held.add(new Held(rule.id(), request, hold, true, withheld));
                        }
                        if (rule.action() instanceof RuleAction.ReturnError error) {
                            answered = Optional.of(error.error());
                        }
                    }
                }
                return answered;
            }
        }

        /**
         * A request the rule matched before it was disarmed completes afterwards: its FaultApplied is recorded
         * although the rule is gone (a disarm leaves matched requests unaffected).
         */
        void recordLateApplied(RuleId rule) {
            synchronized (lock) {
                RequestId request = new RequestId("late" + (++requests));
                EventId observed = record(seq -> new ScenarioEvent.RequestObserved(
                        eventId(seq), seq, clock.instant(), request, KnownKafkaIds.PRODUCE, (short) 9, 1, List.of(), false, Optional.empty()));
                EventId matched = record(seq -> new ScenarioEvent.RuleMatched(
                        eventId(seq), seq, clock.instant(), rule, request, "t-0", Optional.of(observed)));
                record(seq -> new ScenarioEvent.FaultApplied(
                        eventId(seq), seq, clock.instant(), rule, request, RequestPhase.BEFORE_APPLY, "return-error", Optional.of(matched)));
            }
        }

        /** Every event the session recorded, for a test to read independently of any handle. */
        List<ScenarioEvent> recordedEvents() {
            synchronized (lock) {
                return List.copyOf(log);
            }
        }

        private String kind(RuleAction action) {
            if (action instanceof RuleAction.HoldRequest) {
                return "hold-request";
            }
            if (action instanceof RuleAction.WithholdResponse) {
                return "withhold-response";
            }
            return action instanceof RuleAction.ReturnError ? "return-error" : "disconnect";
        }

        private EventId eventId(long sequence) {
            return new EventId("e" + sequence);
        }

        private EventId record(LongFunction<ScenarioEvent> event) {
            long sequence = nextSequence++;
            if (gapAt != 0 && log.size() + 1 == gapAt) {
                sequence = nextSequence++;
            }
            ScenarioEvent recorded = event.apply(sequence);
            log.add(recorded);
            lock.notifyAll();
            return recorded.eventId();
        }

        @Override
        public ClusterSessionId id() {
            return id;
        }

        @Override
        public BootstrapEndpoints bootstrapEndpoints() {
            return new BootstrapEndpoints(List.of(id.value() + ":9092"));
        }

        @Override
        public BackendCapabilities runtimeCapabilities() {
            return capabilities();
        }

        @Override
        public FaultInjectionPort faults() {
            return new FaultInjectionPort() {
                @Override
                public ArmedRule arm(FaultRule rule) {
                    if (failArmOf != null && failArmOf.equals(rule.id().value())) {
                        throw failArmWith != null
                                ? failArmWith
                                : new BackendError.TransportFailure("arming " + rule.id() + " failed", null);
                    }
                    java.util.concurrent.CountDownLatch entered = armEntered;
                    if (entered != null) {
                        entered.countDown();
                    }
                    java.util.concurrent.CountDownLatch gate = armGate;
                    if (gate != null) {
                        boolean interrupted = false;
                        while (true) {
                            try {
                                gate.await();
                                break;
                            } catch (InterruptedException e) {
                                interrupted = true;
                            }
                        }
                        if (interrupted) {
                            Thread.currentThread().interrupt();
                        }
                    }
                    synchronized (lock) {
                        noteOperation("arm:" + rule.id());
                        rules.add(rule);
                        counts.remove(rule.id()); // a new arming counts from nothing
                        armings.merge(rule.id(), 1, Integer::sum);
                        if (installThenFailArmOf != null && installThenFailArmOf.equals(rule.id().value())) {
                            throw new BackendError.TransportFailure("arming " + rule.id() + " timed out after install", null);
                        }
                        EventId armed = record(seq -> new ScenarioEvent.RuleArmed(
                                eventId(seq), seq, clock.instant(), rule.id(), Optional.empty(), stamp(armings.get(rule.id()))));
                        long cursor = log.stream().filter(e -> e.eventId().equals(armed)).findFirst().orElseThrow().sequence();
                        if (acknowledgeAs != null) {
                            return ArmedRule.acknowledged(new RuleId(acknowledgeAs));
                        }
                        return noCursor ? ArmedRule.acknowledged(rule.id()) : new ArmedRule(rule.id(), OptionalLong.of(cursor));
                    }
                }

                @Override
                public ArmedRule armConnection(studio.goodlabs.kafka.kestrel.domain.fault.ConnectionRule rule) {
                    if (failArmOf != null && failArmOf.equals(rule.id().value())) {
                        throw failArmWith != null
                                ? failArmWith
                                : new BackendError.TransportFailure("arming " + rule.id() + " failed", null);
                    }
                    synchronized (lock) {
                        noteOperation("arm-connection:" + rule.id());
                        if (installThenFailArmOf != null && installThenFailArmOf.equals(rule.id().value())) {
                            connectionRules.put(rule.id(), new EventId("none"));
                            throw new BackendError.TransportFailure("arming " + rule.id() + " timed out after install", null);
                        }
                        armings.merge(rule.id(), 1, Integer::sum);
                        EventId armed = record(seq -> new ScenarioEvent.RuleArmed(
                                eventId(seq), seq, clock.instant(), rule.id(), Optional.empty(), stamp(armings.get(rule.id()))));
                        connectionRules.put(rule.id(), armed);
                        long cursor = log.stream().filter(e -> e.eventId().equals(armed)).findFirst().orElseThrow().sequence();
                        return noCursor ? ArmedRule.acknowledged(rule.id()) : new ArmedRule(rule.id(), OptionalLong.of(cursor));
                    }
                }

                @Override
                public List<HoldOutcome> release(RuleId rule) {
                    java.util.concurrent.CountDownLatch gate = releaseGate;
                    if (gate != null) {
                        releaseEntered.countDown();
                        try {
                            gate.await();
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    }
                    synchronized (lock) {
                        noteOperation("release:" + rule);
                        List<Held> mine = held.stream()
                                .filter(h -> h.rule.equals(rule) && h.arming == armings.getOrDefault(rule, 0))
                                .toList();
                        if (mine.isEmpty()) {
                            throw new BackendError.NotFound("rule " + rule + " holds nothing");
                        }
                        List<HoldOutcome> outcomes = new ArrayList<>();
                        for (Held h : mine) {
                            outcomes.add(h.resolve(HoldState.RELEASED, HoldCause.RELEASE_REQUESTED));
                        }
                        return outcomes;
                    }
                }

                @Override
                public void disarm(RuleId rule) {
                    var hook = onDisarm;
                    if (hook != null) hook.accept(rule);
                    java.util.concurrent.CountDownLatch gate = disarmGate;
                    if (gate != null) {
                        boolean interrupted = false;
                        while (true) {
                            try {
                                gate.await();
                                break;
                            } catch (InterruptedException e) {
                                interrupted = true;
                            }
                        }
                        if (interrupted) {
                            Thread.currentThread().interrupt();
                        }
                    }
                    if (failDisarm) {
                        throw new BackendError.TransportFailure("disarming " + rule + " failed", null);
                    }
                    synchronized (lock) {
                        if (!rules.removeIf(r -> r.id().equals(rule)) && connectionRules.remove(rule) == null) {
                            // The backend contract (#160): a rule that is not armed is not found.
                            throw new BackendError.NotFound("no rule " + rule + " is armed");
                        }
                        noteOperation("disarm:" + rule);
                    }
                }
            };
        }

        @Override
        public ClusterMutationPort mutations() {
            return (ClusterMutation mutation) -> {
                try {
                    pause(mutationMillis);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                synchronized (lock) {
                    noteOperation("mutate:" + mutation.kind());
                    if (closingBrokerConnectionsLosesTheConnection && mutation instanceof ClusterMutation.CloseBrokerConnections) {
                        loseConnection();
                    }
                }
            };
        }

        @Override
        public ClusterObservationPort observations() {
            return position -> subscriber -> subscribe((ReplayPosition.From) position, subscriber);
        }

        @Override
        public StateInspectionPort state() {
            return (StateRequest request) -> {
                synchronized (lock) {
                    noteOperation("state:" + request.query().kind());
                    if (closed) {
                        stateReadAfterClose = true;
                        throw new BackendError.Closed("state read after the session closed");
                    }
                }
                java.util.function.Function<StateRequest, StateSnapshot> script = stateScript;
                if (script == null) {
                    throw new BackendError.CapabilityMissing(Set.of(CoreCapabilities.STATE_INSPECTION), "no state scripted");
                }
                return script.apply(request);
            };
        }

        @Override
        public void close() {
            synchronized (lock) {
                if (closed) {
                    return;
                }
                if (failClose) {
                    throw new BackendError.TransportFailure("closing the session failed", null);
                }
                // A hold still held when the session closes is discarded, and recorded, before the stream ends.
                for (Held h : held) {
                    h.resolve(HoldState.DISCARDED, HoldCause.SESSION_CLOSED);
                }
                closed = true;
                operationsAtClose = List.copyOf(operations);
                closes.incrementAndGet();
                lock.notifyAll();
            }
        }

        private void subscribe(ReplayPosition.From from, Flow.Subscriber<? super ScenarioEvent> subscriber) {
            if (failSubscribe) {
                throw new IllegalStateException("subscribing failed");
            }
            Subscription subscription = new Subscription(subscriber, from.sequence());
            synchronized (lock) {
                subscriptions.add(subscription);
            }
            int latency = subscribeLatencyMillis;
            if (latency > 0) {
                Thread late = new Thread(() -> {
                    try {
                        pause(latency);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                    synchronized (lock) {
                        if (closed) {
                            subscriber.onError(new BackendError.NotFound("no session " + id()));
                            return;
                        }
                        liveSubscriptions.incrementAndGet();
                    }
                    subscriber.onSubscribe(subscription);
                    subscription.run();
                }, "scripted-late-subscription");
                late.setDaemon(true);
                late.start();
                return;
            }
            liveSubscriptions.incrementAndGet();
            subscriber.onSubscribe(subscription);
            if (replayInline) {
                subscription.deliver(true);
            }
            Thread thread = new Thread(subscription::run, "scripted-delivery");
            thread.setDaemon(true);
            thread.start();
        }

        private final class Subscription implements Flow.Subscription {
            private final Flow.Subscriber<? super ScenarioEvent> subscriber;
            private final long first;
            private long demand;
            private boolean cancelled;
            private boolean ended;
            /** Events whose subscriber has returned from {@code onNext}. */
            private int handled;

            /** Whether an event recorded for this subscription has not yet been handled (call with the lock held). */
            boolean pending() {
                if (cancelled || ended) {
                    return false;
                }
                long wanted = log.stream().filter(e -> e.sequence() >= first).count();
                return handled < wanted && !(loseAfter != 0 && handled >= loseAfter);
            }

            Subscription(Flow.Subscriber<? super ScenarioEvent> subscriber, long first) {
                this.subscriber = subscriber;
                this.first = first;
            }

            @Override
            public void request(long n) {
                synchronized (lock) {
                    demand += n;
                    lock.notifyAll();
                }
            }

            @Override
            public void cancel() {
                synchronized (lock) {
                    if (!cancelled && !ended) {
                        liveSubscriptions.decrementAndGet();
                    }
                    cancelled = true;
                    lock.notifyAll();
                }
            }

            private void end() {
                synchronized (lock) {
                    if (!cancelled && !ended) {
                        ended = true;
                        liveSubscriptions.decrementAndGet();
                    }
                }
            }

            private int delivered;
            private int index;

            void run() {
                deliver(false);
            }

            /**
             * Delivers events as {@link #run} does; with {@code replayOnly} it returns, instead of waiting, as soon as nothing
             * recorded is left to hand over (the history replayed by the call that subscribes, on that call's own thread).
             */
            void deliver(boolean replayOnly) {
                try {
                    while (true) {
                        ScenarioEvent next;
                        synchronized (lock) {
                            while (true) {
                                if (cancelled) {
                                    return;
                                }
                                while (index < log.size() && log.get(index).sequence() < first) {
                                    index++;
                                }
                                if (index < log.size() && demand > 0) {
                                    next = log.get(index++);
                                    demand--;
                                    break;
                                }
                                if (replayOnly && (index >= log.size() || demand <= 0 || closed)) {
                                    return;
                                }
                                if (closed && index >= log.size()) {
                                    if (neverComplete) {
                                        lock.wait();
                                        continue;
                                    }
                                    end();
                                    subscriber.onComplete();
                                    return;
                                }
                                lock.wait();
                            }
                        }
                        if (loseAfter != 0 && delivered >= loseAfter) {
                            end();
                            subscriber.onError(new BackendError.ObservationLost(next.sequence(), next.sequence() + 1));
                            return;
                        }
                        synchronized (lock) {
                            while (deliveryHeld && !cancelled) {
                                lock.wait();
                            }
                        }
                        pause(deliveryLagMillis);
                        subscriber.onNext(next);
                        delivered++;
                        synchronized (lock) {
                            handled++;
                            lock.notifyAll();
                        }
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        }
    }
}
