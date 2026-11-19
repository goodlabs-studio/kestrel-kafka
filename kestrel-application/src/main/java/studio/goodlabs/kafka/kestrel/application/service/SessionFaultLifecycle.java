package studio.goodlabs.kafka.kestrel.application.service;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.Flow;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import studio.goodlabs.kafka.kestrel.application.port.in.FaultHandle;
import studio.goodlabs.kafka.kestrel.application.port.in.FaultLifecycle;
import studio.goodlabs.kafka.kestrel.application.port.in.FaultState;
import studio.goodlabs.kafka.kestrel.application.port.in.FaultWait;
import studio.goodlabs.kafka.kestrel.application.port.out.ArmedRule;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.capability.ObservationCapabilities;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleAction;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;

/**
 * {@link FaultLifecycle} over any session's ports, so every backend gets the same handle without a
 * new port method. A handle holds one subscription, from the cursor arming returned, and keeps only
 * counters and the first event of each kind: its memory does not grow with the events of the session,
 * and the subscription is cancelled when the handle is disarmed, so repeated use accumulates nothing.
 *
 * <p>The ledger's lock guards its own state only, never a call into the backend.
 */
public final class SessionFaultLifecycle implements FaultLifecycle {

    private static final int BATCH = 128;

    private final ClusterSession session;
    private final Object ledger = new Object();
    private final Map<RuleId, Handle> live = new LinkedHashMap<>();
    private final Set<RuleId> arming = new HashSet<>();

    public SessionFaultLifecycle(ClusterSession session) {
        this.session = Objects.requireNonNull(session, "session");
    }

    @Override
    public FaultHandle arm(FaultRule rule) {
        Objects.requireNonNull(rule, "rule");
        synchronized (ledger) {
            if (live.containsKey(rule.id()) || !arming.add(rule.id())) {
                throw new IllegalStateException("rule " + rule.id() + " is already armed through this lifecycle");
            }
        }
        Handle handle = null;
        try {
            ArmedRule armed = session.faults().arm(rule);
            if (armed == null || !rule.id().equals(armed.id())) {
                throw new BackendError.TransportFailure(
                        "armed rule " + rule.id() + " and the backend acknowledged " + (armed == null ? "nothing" : armed.id()),
                        null);
            }
            handle = new Handle(rule, armed);
            synchronized (ledger) {
                live.put(rule.id(), handle);
            }
            handle.subscribe();
            return handle;
        } catch (RuntimeException | Error e) {
            if (handle != null) {
                synchronized (ledger) {
                    live.remove(rule.id());
                }
                handle.release();
            }
            throw e;
        } finally {
            synchronized (ledger) {
                arming.remove(rule.id());
            }
        }
    }

    @Override
    public List<RuleId> armed() {
        synchronized (ledger) {
            return List.copyOf(live.keySet());
        }
    }

    @Override
    public Reset reset() {
        List<Handle> handles;
        synchronized (ledger) {
            handles = new ArrayList<>(live.values());
        }
        List<RuleId> disarmed = new ArrayList<>();
        Map<RuleId, String> residual = new LinkedHashMap<>();
        for (int i = handles.size() - 1; i >= 0; i--) {
            Handle handle = handles.get(i);
            try {
                handle.disarm();
                disarmed.add(handle.id());
            } catch (RuntimeException e) {
                residual.put(handle.id(), e.getClass().getSimpleName() + ": " + e.getMessage());
            }
        }
        return new Reset(disarmed, residual);
    }

    private final class Handle implements FaultHandle, Flow.Subscriber<ScenarioEvent> {
        private final RuleId id;
        private final boolean acts;
        private final OptionalLong cursor;
        private final ReentrantLock lock = new ReentrantLock();
        private final Condition changed = lock.newCondition();
        private int hits;
        private int applied;
        private ScenarioEvent firstMatch;
        private ScenarioEvent firstApplied;
        private long expected;
        private int consumed;
        private Flow.Subscription subscription;
        private Throwable failure;
        private boolean streamCompleted;
        private boolean released;

        Handle(FaultRule rule, ArmedRule armed) {
            this.id = rule.id();
            this.acts = !(rule.action() instanceof RuleAction.Observe);
            this.cursor = armed.replayCursor();
            this.expected = cursor.orElse(0);
        }

        void subscribe() {
            if (cursor.isPresent()) {
                session.observations().events(ReplayPosition.from(cursor.getAsLong())).subscribe(this);
            }
        }

        @Override
        public RuleId id() {
            return id;
        }

        @Override
        public OptionalLong replayCursor() {
            return cursor;
        }

        private void requireObservation() {
            if (cursor.isEmpty()) {
                throw new BackendError.CapabilityMissing(
                        Set.of(CoreCapabilities.OBSERVATION),
                        "rule " + id + " was armed without a replay cursor: the session offers no observation, so "
                                + "hits and waits cannot be answered");
            }
        }

        /** A wait for an event type the session does not record could only ever time out, so it is refused. */
        private void requireEvent(CapabilityId event) {
            if (!session.runtimeCapabilities().supports(event)) {
                throw new BackendError.CapabilityMissing(
                        Set.of(event),
                        "the session does not record " + event + ", so waiting for it on rule " + id
                                + " could never succeed");
            }
        }

        @Override
        public FaultState state() {
            lock.lock();
            try {
                if (released) {
                    return FaultState.DISARMED;
                }
                if (applied > 0) {
                    return FaultState.APPLIED;
                }
                return hits > 0 ? FaultState.MATCHED : FaultState.ARMED;
            } finally {
                lock.unlock();
            }
        }

        @Override
        public int hits() {
            requireObservation();
            lock.lock();
            try {
                return hits;
            } finally {
                lock.unlock();
            }
        }

        @Override
        public int applied() {
            requireObservation();
            lock.lock();
            try {
                return applied;
            } finally {
                lock.unlock();
            }
        }

        @Override
        public FaultWait waitMatched(Duration timeout) {
            return await(timeout, false);
        }

        @Override
        public FaultWait waitFired(Duration timeout) {
            return await(timeout, acts);
        }

        private FaultWait await(Duration timeout, boolean effect) {
            Objects.requireNonNull(timeout, "timeout");
            if (timeout.isZero() || timeout.isNegative()) {
                throw new IllegalArgumentException("a wait needs a positive bound: " + timeout);
            }
            requireObservation();
            requireEvent(effect ? ObservationCapabilities.FAULT_APPLIED : ObservationCapabilities.RULE_MATCHED);
            long limit;
            try {
                limit = Math.addExact(System.nanoTime(), timeout.toNanos());
            } catch (ArithmeticException tooLong) {
                limit = Long.MAX_VALUE;
            }
            lock.lock();
            try {
                while (true) {
                    ScenarioEvent event = effect ? firstApplied : firstMatch;
                    if (event != null) {
                        return new FaultWait.Fired(event);
                    }
                    if (failure != null) {
                        return new FaultWait.ObservationFailed(failure);
                    }
                    if (released || streamCompleted) {
                        return new FaultWait.Released();
                    }
                    long remaining = limit - System.nanoTime();
                    if (remaining <= 0) {
                        return new FaultWait.TimedOut(timeout, hits);
                    }
                    try {
                        changed.awaitNanos(remaining);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return new FaultWait.Interrupted();
                    }
                }
            } finally {
                lock.unlock();
            }
        }

        @Override
        public void disarm() {
            lock.lock();
            try {
                if (released) {
                    return;
                }
            } finally {
                lock.unlock();
            }
            session.faults().disarm(id);
            synchronized (ledger) {
                live.remove(id, this);
            }
            release();
        }

        /** Marks the handle released and cancels its subscription. */
        void release() {
            Flow.Subscription toCancel;
            lock.lock();
            try {
                released = true;
                toCancel = subscription;
                changed.signalAll();
            } finally {
                lock.unlock();
            }
            if (toCancel != null) {
                toCancel.cancel();
            }
        }

        @Override
        public void onSubscribe(Flow.Subscription s) {
            boolean cancel;
            lock.lock();
            try {
                subscription = s;
                cancel = released;
            } finally {
                lock.unlock();
            }
            if (cancel) {
                s.cancel();
            } else {
                s.request(BATCH);
            }
        }

        @Override
        public void onNext(ScenarioEvent event) {
            boolean more = false;
            Flow.Subscription toCancel = null;
            lock.lock();
            try {
                if (released || failure != null || streamCompleted) {
                    return;
                }
                if (event.sequence() != expected) {
                    failure = new IllegalStateException("the observation stream is not gap-free: expected sequence "
                            + expected + " but received " + event.sequence());
                    toCancel = subscription;
                } else {
                    expected++;
                    more = ++consumed % (BATCH / 2) == 0;
                    if (event instanceof ScenarioEvent.RuleMatched matched && matched.ruleId().equals(id)) {
                        hits++;
                        if (firstMatch == null) {
                            firstMatch = event;
                        }
                    } else if (event instanceof ScenarioEvent.FaultApplied fault && fault.ruleId().equals(id)) {
                        applied++;
                        if (firstApplied == null) {
                            firstApplied = event;
                        }
                    }
                }
                changed.signalAll();
            } finally {
                lock.unlock();
            }
            if (toCancel != null) {
                toCancel.cancel();
            } else if (more) {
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
                streamCompleted = true;
                changed.signalAll();
            } finally {
                lock.unlock();
            }
        }
    }
}
