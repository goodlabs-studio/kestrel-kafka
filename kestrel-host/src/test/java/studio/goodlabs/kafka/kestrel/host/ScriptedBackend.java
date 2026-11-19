package studio.goodlabs.kafka.kestrel.host;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Flow;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendProvider;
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
import studio.goodlabs.kafka.kestrel.domain.event.EventId;
import studio.goodlabs.kafka.kestrel.domain.event.RequestId;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;
import studio.goodlabs.kafka.kestrel.domain.state.StateRequest;
import studio.goodlabs.kafka.kestrel.domain.state.StateSnapshot;

/**
 * A backend for the host's tests: it records events when a test says so, with a gap-free sequence, and delivers them to
 * subscribers from another thread, ending a subscription with a normal completion only after the session closed and every
 * event was delivered, as the port promises. A double for the host's semantics, not a simulator.
 */
final class ScriptedBackend implements ClusterBackend, BackendProvider {

    static final Set<CapabilityId> ADVERTISED =
            Set.of(CoreCapabilities.OBSERVATION, ObservationCapabilities.REQUEST_OBSERVED);

    final List<Session> sessions = new ArrayList<>();
    final AtomicInteger closes = new AtomicInteger();
    /** Closing a session fails with a transport failure and leaves it open. */
    volatile boolean failClose;
    /** When set, a close signals closeEntered and then blocks until this opens: a close that is in flight. */
    volatile java.util.concurrent.CountDownLatch closeGate;
    volatile java.util.concurrent.CountDownLatch closeEntered;
    /** Starting a session throws, as a backend that broke would. */
    volatile boolean failStart;
    /** How a session answers a state read; null leaves state inspection unadvertised (the port refuses, never answers). */
    volatile Function<StateRequest, StateSnapshot> stateScript;
    /** State reads that reached a session. */
    final AtomicInteger stateReads = new AtomicInteger();

    @Override
    public String name() {
        return "scripted";
    }

    @Override
    public ClusterBackend create(Map<String, String> config) {
        if (!config.isEmpty() && !config.containsKey("ok")) {
            throw new IllegalArgumentException("unknown option(s) " + config.keySet());
        }
        return this;
    }

    @Override
    public BackendCapabilities capabilities() {
        return new BackendCapabilities(ADVERTISED);
    }

    @Override
    public PreflightResult preflight(ClusterSpecification spec, Set<CapabilityRequirement> required) {
        Set<CapabilityId> missing = capabilities().missing(required);
        return missing.isEmpty() ? new PreflightResult.Supported() : new PreflightResult.Unsupported(missing, "missing " + missing);
    }

    @Override
    public synchronized ClusterSession start(ClusterSpecification spec) {
        if (failStart) {
            throw new IllegalStateException("the backend broke while starting");
        }
        Session session = new Session("scripted-" + (sessions.size() + 1));
        sessions.add(session);
        return session;
    }

    synchronized Session last() {
        return sessions.get(sessions.size() - 1);
    }

    synchronized int open() {
        return (int) sessions.stream().filter(s -> !s.isClosed()).count();
    }

    final class Session implements ClusterSession {
        private final ClusterSessionId id;
        private final Object lock = new Object();
        private final List<ScenarioEvent> log = new ArrayList<>();
        private boolean closed;
        private int requests;

        Session(String id) {
            this.id = new ClusterSessionId(id);
        }

        /** One request reaches the cluster and is observed, with no typed field reported. */
        void request() {
            record(false);
        }

        /** One request that also carries a producer identity, so a typed field is present on exactly this event. */
        void requestWithProducer() {
            record(true);
        }

        /** One request whose observation is large: it names a partition of a topic with a long name. */
        void largeRequest(int bytes) {
            synchronized (lock) {
                long seq = log.size() + 1;
                log.add(new ScenarioEvent.RequestObserved(
                        new EventId("e" + seq), seq, Instant.now(), new RequestId("big" + seq), KafkaApiKey.of(0), (short) 9, 1,
                        List.of(new studio.goodlabs.kafka.kestrel.domain.event.PartitionReference(
                                new studio.goodlabs.kafka.kestrel.domain.event.TopicReference.Resolved("x".repeat(bytes)), 0)),
                        false, Optional.empty()));
                lock.notifyAll();
            }
        }

        private void record(boolean producer) {
            synchronized (lock) {
                long seq = log.size() + 1;
                RequestId request = new RequestId("r" + (++requests));
                Optional<studio.goodlabs.kafka.kestrel.domain.event.ProducerIdentity> identity = producer
                        ? Optional.of(new studio.goodlabs.kafka.kestrel.domain.event.ProducerIdentity(
                                7L, (short) 1, Optional.empty(), List.of(), false))
                        : Optional.empty();
                log.add(new ScenarioEvent.RequestObserved(
                        new EventId("e" + seq), seq, Instant.now(), request, KafkaApiKey.of(0), (short) 9, 1, List.of(), false,
                        identity, Optional.empty(), Optional.empty(), Optional.empty()));
                lock.notifyAll();
            }
        }

        boolean isClosed() {
            synchronized (lock) {
                return closed;
            }
        }

        @Override
        public ClusterSessionId id() {
            return id;
        }

        @Override
        public BootstrapEndpoints bootstrapEndpoints() {
            return new BootstrapEndpoints(List.of("127.0.0.1:9092"));
        }

        @Override
        public BackendCapabilities runtimeCapabilities() {
            return capabilities();
        }

        @Override
        public FaultInjectionPort faults() {
            throw new BackendError.CapabilityMissing(Set.of(CoreCapabilities.FAULT_ARMING), "no faults");
        }

        @Override
        public ClusterMutationPort mutations() {
            throw new BackendError.CapabilityMissing(Set.of(CoreCapabilities.CLUSTER_MUTATION), "no mutations");
        }

        @Override
        public StateInspectionPort state() {
            return request -> {
                Function<StateRequest, StateSnapshot> script = stateScript;
                if (script == null) {
                    throw new BackendError.CapabilityMissing(Set.of(CoreCapabilities.STATE_INSPECTION), "no state");
                }
                stateReads.incrementAndGet();
                synchronized (lock) {
                    if (closed) {
                        throw new BackendError.Closed("state read after the session closed");
                    }
                }
                return script.apply(request);
            };
        }

        @Override
        public ClusterObservationPort observations() {
            return position -> subscriber -> subscribe(position, subscriber);
        }

        @Override
        public void close() {
            java.util.concurrent.CountDownLatch gate = closeGate;
            if (gate != null) {
                closeEntered.countDown();
                try {
                    gate.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            synchronized (lock) {
                if (closed) {
                    return;
                }
                if (failClose) {
                    throw new BackendError.TransportFailure("closing the session failed", null);
                }
                closed = true;
                closes.incrementAndGet();
                lock.notifyAll();
            }
        }

        private void subscribe(ReplayPosition position, Flow.Subscriber<? super ScenarioEvent> subscriber) {
            long first;
            synchronized (lock) {
                first = position instanceof ReplayPosition.From from ? from.sequence() : log.size() + 1L;
            }
            Delivery delivery = new Delivery(subscriber, first);
            subscriber.onSubscribe(delivery);
            Thread thread = new Thread(delivery::run, "scripted-delivery");
            thread.setDaemon(true);
            thread.start();
        }

        private final class Delivery implements Flow.Subscription {
            private final Flow.Subscriber<? super ScenarioEvent> subscriber;
            private long next;
            private long demand;
            private boolean cancelled;

            Delivery(Flow.Subscriber<? super ScenarioEvent> subscriber, long first) {
                this.subscriber = subscriber;
                this.next = first;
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
                    cancelled = true;
                    lock.notifyAll();
                }
            }

            void run() {
                try {
                    while (true) {
                        ScenarioEvent event;
                        synchronized (lock) {
                            while (true) {
                                if (cancelled) {
                                    return;
                                }
                                if (next <= log.size() && demand > 0) {
                                    event = log.get((int) (next - 1));
                                    next++;
                                    demand--;
                                    break;
                                }
                                if (closed && next > log.size()) {
                                    subscriber.onComplete();
                                    return;
                                }
                                lock.wait();
                            }
                        }
                        subscriber.onNext(event);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        }
    }
}
