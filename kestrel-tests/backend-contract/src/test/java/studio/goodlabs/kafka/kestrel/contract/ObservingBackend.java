package studio.goodlabs.kafka.kestrel.contract;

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
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSessionId;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.event.ConnectionCloseReason;
import studio.goodlabs.kafka.kestrel.domain.event.EventId;
import studio.goodlabs.kafka.kestrel.domain.event.RequestId;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleAction;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.Flow;
import java.util.concurrent.atomic.AtomicLong;

/**
 * A test double that implements the observation contract (ADR-0006) in memory: a count-bounded
 * recorder with a gap-free sequence, strict replay and per-subscription failure. It exists to show
 * that the contract can be passed and, with a {@link Flaw}, that each rule it states is really
 * checked. It is a double for the contract suite, not a simulator.
 */
final class ObservingBackend implements ClusterBackend {

    /** One deliberate departure from the contract. */
    enum Flaw {
        NONE,
        /** arm acknowledges but never returns the cursor. */
        NO_CURSOR,
        /** arm returns a cursor that is not its RuleArmed event. */
        WRONG_CURSOR,
        /** The sequence skips a number now and then. */
        GAPS,
        /** An evicted start position silently starts from the oldest retained event. */
        STARTS_AT_OLDEST,
        /** A subscriber whose next event was evicted is handed a later one. */
        SKIPS_AHEAD,
        /** A subscription lost to eviction fails every other subscription too. */
        LOSS_POISONS_ALL,
        /** A live subscription replays what was retained before it. */
        LIVE_REPLAYS_RETAINED,
        /** Closing completes subscriptions without delivering what they still need. */
        CLOSE_DROPS_RETAINED,
        /** Closing completes normally even when a needed event was evicted. */
        CLOSE_COMPLETES_OVER_GAP,
        /** ResponseWritten is advertised but never recorded. */
        OMITS_RESPONSE_WRITTEN,
        /** RuleMatched is recorded with no relation to its request. */
        MATCHED_WITHOUT_CAUSE_ORDER,
        /** ConnectionClosed is recorded before the request that caused it. */
        CLOSE_BEFORE_REQUEST
    }

    static final Set<CapabilityId> ALL_OBSERVATION = Set.of(
            CoreCapabilities.FAULT_ARMING,
            CoreCapabilities.OBSERVATION,
            ObservationCapabilities.RULE_ARMED,
            ObservationCapabilities.REQUEST_OBSERVED,
            ObservationCapabilities.RULE_MATCHED,
            ObservationCapabilities.FAULT_APPLIED,
            ObservationCapabilities.RESPONSE_WRITTEN,
            ObservationCapabilities.CONNECTION_CLOSED);

    private final Set<CapabilityId> advertised;
    private final int retention;
    private final Flaw flaw;
    private final AtomicLong sessions = new AtomicLong();
    private final List<Session> started = new ArrayList<>();

    ObservingBackend(Set<CapabilityId> advertised, int retention, Flaw flaw) {
        this.advertised = Set.copyOf(advertised);
        this.retention = retention;
        this.flaw = flaw;
    }

    @Override
    public BackendCapabilities capabilities() {
        return new BackendCapabilities(advertised);
    }

    @Override
    public PreflightResult preflight(ClusterSpecification spec, Set<CapabilityRequirement> required) {
        Set<CapabilityId> missing = capabilities().missing(required);
        return missing.isEmpty()
                ? new PreflightResult.Supported()
                : new PreflightResult.Unsupported(missing, "observing double does not provide " + missing);
    }

    @Override
    public ClusterSession start(ClusterSpecification spec) {
        Session session = new Session("observing-" + sessions.incrementAndGet());
        synchronized (started) {
            started.add(session);
        }
        return session;
    }

    /** What a backend's test class supplies: one request handled, with the events a real backend would record. */
    ObservationTraffic traffic() {
        return (session, rule) -> ((Session) session).handle(rule);
    }

    private final class Session implements ClusterSession {

        private final ClusterSessionId id;
        private final Object lock = new Object();
        private final List<ScenarioEvent> retained = new ArrayList<>();
        private final List<Subscription> subscriptions = new ArrayList<>();
        private long nextSequence = 1;
        private long requests;
        private boolean closed;

        Session(String id) {
            this.id = new ClusterSessionId(id);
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
                    if (!advertised.contains(CoreCapabilities.FAULT_ARMING)) {
                        throw missing(CoreCapabilities.FAULT_ARMING);
                    }
                    if (!advertised.contains(CoreCapabilities.OBSERVATION)) {
                        return ArmedRule.acknowledged(rule.id());
                    }
                    long sequence = record(seq -> new ScenarioEvent.RuleArmed(
                            eventId(seq), seq, Instant.now(), rule.id(), Optional.empty()));
                    if (flaw == Flaw.NO_CURSOR) {
                        return ArmedRule.acknowledged(rule.id());
                    }
                    return new ArmedRule(rule.id(), OptionalLong.of(flaw == Flaw.WRONG_CURSOR ? sequence + 1 : sequence));
                }

                @Override
                public void disarm(RuleId ruleId) {
                    if (!advertised.contains(CoreCapabilities.FAULT_ARMING)) {
                        throw missing(CoreCapabilities.FAULT_ARMING);
                    }
                }
            };
        }

        @Override
        public ClusterMutationPort mutations() {
            return mutation -> {
                throw missing(CoreCapabilities.CLUSTER_MUTATION);
            };
        }

        @Override
        public ClusterObservationPort observations() {
            if (!advertised.contains(CoreCapabilities.OBSERVATION)) {
                return position -> {
                    throw missing(CoreCapabilities.OBSERVATION);
                };
            }
            return this::publisher;
        }

        @Override
        public StateInspectionPort state() {
            return query -> {
                throw missing(CoreCapabilities.STATE_INSPECTION);
            };
        }

        @Override
        public void close() {
            synchronized (lock) {
                if (closed) {
                    return;
                }
                closed = true;
                for (Subscription subscription : List.copyOf(subscriptions)) {
                    subscription.drain();
                }
            }
        }

        // --- the recorder ---

        private EventId eventId(long sequence) {
            return new EventId("e" + sequence);
        }

        /** Records one event: assigns the sequence and appends atomically, evicts past the retention, wakes subscribers. */
        long record(java.util.function.LongFunction<ScenarioEvent> event) {
            synchronized (lock) {
                long sequence = nextSequence++;
                if (flaw == Flaw.GAPS && sequence % 3 == 0) {
                    sequence = nextSequence++;
                }
                retained.add(event.apply(sequence));
                while (retained.size() > retention) {
                    retained.remove(0);
                }
                for (Subscription subscription : List.copyOf(subscriptions)) {
                    subscription.drain();
                }
                return sequence;
            }
        }

        private long oldest() {
            return retained.isEmpty() ? nextSequence : retained.get(0).sequence();
        }

        private Optional<ScenarioEvent> find(long sequence) {
            return retained.stream().filter(e -> e.sequence() == sequence).findFirst();
        }

        private Flow.Publisher<ScenarioEvent> publisher(ReplayPosition position) {
            return subscriber -> {
                synchronized (lock) {
                    long start;
                    if (position instanceof ReplayPosition.From from) {
                        start = from.sequence();
                    } else {
                        start = flaw == Flaw.LIVE_REPLAYS_RETAINED ? oldest() : nextSequence;
                    }
                    if (flaw == Flaw.STARTS_AT_OLDEST && start < oldest()) {
                        start = oldest();
                    }
                    Subscription subscription = new Subscription(subscriber, start);
                    subscriptions.add(subscription);
                    subscriber.onSubscribe(subscription);
                    subscription.drain();
                }
            };
        }

        private final class Subscription implements Flow.Subscription {
            private final Flow.Subscriber<? super ScenarioEvent> subscriber;
            private long needed;
            private long demand;
            private boolean ended;

            Subscription(Flow.Subscriber<? super ScenarioEvent> subscriber, long needed) {
                this.subscriber = subscriber;
                this.needed = needed;
            }

            @Override
            public void request(long n) {
                synchronized (lock) {
                    demand = demand + n < 0 ? Long.MAX_VALUE : demand + n;
                    drain();
                }
            }

            @Override
            public void cancel() {
                synchronized (lock) {
                    ended = true;
                    subscriptions.remove(this);
                }
            }

            /** Delivers what is needed and available; fails at an evicted event; completes after close once drained. */
            void drain() {
                if (ended) {
                    return;
                }
                if (closed && flaw == Flaw.CLOSE_DROPS_RETAINED) {
                    finish(null);
                    return;
                }
                // A subscriber fails where it needs an evicted event: when it asks for one, or when the session closes under it.
                while (!ended && (demand > 0 || closed) && needed < nextSequence && find(needed).isEmpty()
                        && needed < oldest()) {
                    if (flaw == Flaw.SKIPS_AHEAD) {
                        needed = oldest();
                        continue;
                    }
                    if (closed && flaw == Flaw.CLOSE_COMPLETES_OVER_GAP) {
                        finish(null);
                        return;
                    }
                    lose(new BackendError.ObservationLost(needed, oldest()));
                    return;
                }
                while (!ended && demand > 0) {
                    Optional<ScenarioEvent> next = find(needed);
                    if (next.isEmpty()) {
                        break;
                    }
                    subscriber.onNext(next.get());
                    needed = next.get().sequence() + 1;
                    if (demand != Long.MAX_VALUE) {
                        demand--;
                    }
                }
                if (!ended && closed && find(needed).isEmpty() && needed >= oldest() && !hasLater()) {
                    finish(null);
                }
            }

            private boolean hasLater() {
                return retained.stream().anyMatch(e -> e.sequence() >= needed);
            }

            private void lose(BackendError.ObservationLost lost) {
                if (flaw == Flaw.LOSS_POISONS_ALL) {
                    for (Subscription other : List.copyOf(subscriptions)) {
                        other.finish(lost);
                    }
                    return;
                }
                finish(lost);
            }

            private void finish(Throwable error) {
                if (ended) {
                    return;
                }
                ended = true;
                subscriptions.remove(this);
                if (error == null) {
                    subscriber.onComplete();
                } else {
                    subscriber.onError(error);
                }
            }
        }

        // --- traffic ---

        /**
         * One matching request: the events a backend would record for it, each only if the backend
         * advertises that type (an event type is never recorded, or advertised, without its cause).
         */
        void handle(FaultRule rule) {
            long requestNumber;
            synchronized (lock) {
                requestNumber = ++requests;
            }
            RequestId request = new RequestId("req-" + requestNumber);
            boolean disconnect = rule.action() instanceof RuleAction.DisconnectConnection;
            boolean closes = advertised.contains(ObservationCapabilities.CONNECTION_CLOSED);
            if (flaw == Flaw.CLOSE_BEFORE_REQUEST && disconnect && closes) {
                record(seq -> new ScenarioEvent.ConnectionClosed(
                        eventId(seq), seq, Instant.now(), ConnectionCloseReason.FAULT, Optional.of(request), Optional.empty()));
            }
            EventId cause = null;
            if (advertised.contains(ObservationCapabilities.REQUEST_OBSERVED)) {
                cause = eventId(record(seq -> new ScenarioEvent.RequestObserved(
                        eventId(seq), seq, Instant.now(), request, rule.selector().api(), (short) 9, 0, List.of(), false,
                        Optional.empty())));
                EventId observed = cause;
                if (advertised.contains(ObservationCapabilities.RULE_MATCHED)) {
                    cause = eventId(record(seq -> new ScenarioEvent.RuleMatched(
                            eventId(seq), seq, Instant.now(), rule.id(), request, "scope",
                            Optional.of(flaw == Flaw.MATCHED_WITHOUT_CAUSE_ORDER ? eventId(seq + 100) : observed))));
                    EventId matched = cause;
                    if (advertised.contains(ObservationCapabilities.FAULT_APPLIED)) {
                        cause = eventId(record(seq -> new ScenarioEvent.FaultApplied(
                                eventId(seq), seq, Instant.now(), rule.id(), request, rule.phase(),
                                rule.action().getClass().getSimpleName(), Optional.of(matched))));
                    }
                }
            }
            if (cause == null) {
                return;
            }
            EventId last = cause;
            if (disconnect) {
                if (closes && flaw != Flaw.CLOSE_BEFORE_REQUEST) {
                    record(seq -> new ScenarioEvent.ConnectionClosed(
                            eventId(seq), seq, Instant.now(), ConnectionCloseReason.FAULT, Optional.of(request),
                            Optional.of(last)));
                }
            } else if (advertised.contains(ObservationCapabilities.RESPONSE_WRITTEN)
                    && flaw != Flaw.OMITS_RESPONSE_WRITTEN) {
                Optional<studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode> error =
                        rule.action() instanceof RuleAction.ReturnError e ? Optional.of(e.error()) : Optional.empty();
                record(seq -> new ScenarioEvent.ResponseWritten(
                        eventId(seq), seq, Instant.now(), request, error, Optional.of(last)));
            }
        }

        private BackendError.CapabilityMissing missing(CapabilityId capability) {
            return new BackendError.CapabilityMissing(Set.of(capability), "observing double does not support " + capability);
        }
    }
}
