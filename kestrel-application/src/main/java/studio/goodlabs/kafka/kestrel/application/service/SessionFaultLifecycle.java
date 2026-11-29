// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.service;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;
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
import studio.goodlabs.kafka.kestrel.domain.event.HoldId;
import studio.goodlabs.kafka.kestrel.domain.event.HoldOutcome;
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
    private final Duration resetWait;
    private final Object ledger = new Object();
    private final Map<RuleId, Handle> live = new LinkedHashMap<>();
    /** Arms in flight, each with its ticket, so disarmAll waits for these arms and not for later ones. */
    private final Map<RuleId, Long> arming = new LinkedHashMap<>();
    /**
     * Rules a failed arm could not disarm: still active on the backend or, after an arm that threw, possibly
     * active (effect-unknown), so still reported until a disarm that returns reconciles them.
     */
    private final Map<RuleId, String> stranded = new LinkedHashMap<>();
    private long tickets;
    private final TimeSource time;
    /** The rule ids this lifecycle has armed and had acknowledged, ever: an id seen here before has an earlier arming. */
    private final java.util.Set<RuleId> everArmed = new java.util.HashSet<>();

    public SessionFaultLifecycle(ClusterSession session) {
        this(session, Duration.ofSeconds(10), TimeSource.system());
    }

    SessionFaultLifecycle(ClusterSession session, Duration resetWait) {
        this(session, resetWait, TimeSource.system());
    }

    /** {@code time} is the time of the execution that owns the session: every bound below is measured against it. */
    SessionFaultLifecycle(ClusterSession session, Duration resetWait, TimeSource time) {
        this.session = Objects.requireNonNull(session, "session");
        this.resetWait = Objects.requireNonNull(resetWait, "resetWait");
        this.time = Objects.requireNonNull(time, "time");
    }

    @Override
    public FaultHandle arm(FaultRule rule) {
        Objects.requireNonNull(rule, "rule");
        long ticket;
        synchronized (ledger) {
            if (live.containsKey(rule.id()) || stranded.containsKey(rule.id()) || arming.containsKey(rule.id())) {
                throw new IllegalStateException("rule " + rule.id() + " is already armed through this lifecycle");
            }
            ticket = ++tickets;
            arming.put(rule.id(), ticket);
        }
        Handle handle = null;
        try {
            ArmedRule armed;
            try {
                armed = session.faults().arm(rule);
            } catch (RuntimeException | Error e) {
                // An arm that throws is effect-unknown: the backend may have installed the rule before the failure
                // (a transport failure or a timeout says nothing about the install). Disarm by the id the caller
                // supplied; what cannot be disarmed stays in the ledger as potentially residual.
                abandon(rule.id(), null, null, e);
                throw e;
            }
            try {
                if (armed == null || !rule.id().equals(armed.id())) {
                    throw new BackendError.TransportFailure(
                            "armed rule " + rule.id() + " and the backend acknowledged "
                                    + (armed == null ? "nothing" : armed.id()),
                            null);
                }
                boolean first;
                synchronized (ledger) {
                    first = everArmed.add(rule.id());
                }
                handle = new Handle(rule, armed, first);
                synchronized (ledger) {
                    live.put(rule.id(), handle);
                }
                handle.subscribe();
                return handle;
            } catch (RuntimeException | Error e) {
                abandon(rule.id(), armed == null ? null : armed.id(), handle, e);
                throw e;
            }
        } finally {
            synchronized (ledger) {
                arming.remove(rule.id(), ticket);
                ledger.notifyAll();
            }
        }
    }

    /**
     * An arm failed, after the backend acknowledged it or by throwing (effect-unknown): the rule must not stay
     * active behind a failure. A disarm that returns, or that the backend answers with {@code not-found} (it holds
     * no such rule), is the proof of absence and reconciles the rule; a disarm that throws anything else (a
     * timeout, a lost connection, an unresolved call) does not say that the rule is gone, and is read
     * conservatively as unreconciled.
     * The backend is asked to disarm (the rule, and the id it acknowledged if that differs); what cannot be
     * disarmed is kept in the ledger as stranded, so {@link #armed()} and {@link #disarmAll()} still report it,
     * and the failure of the cleanup is attached to the original failure, which is what the caller sees.
     */
    private void abandon(RuleId rule, RuleId acknowledged, Handle handle, Throwable original) {
        synchronized (ledger) {
            live.remove(rule);
        }
        if (handle != null) {
            try {
                handle.stopListening();
            } catch (RuntimeException e) {
                original.addSuppressed(e);
            }
        }
        Set<RuleId> toDisarm = new LinkedHashSet<>();
        toDisarm.add(rule);
        if (acknowledged != null) {
            toDisarm.add(acknowledged);
        }
        for (RuleId id : toDisarm) {
            try {
                Disarming.toAbsence(session.faults(), id);
            } catch (RuntimeException | Error e) {
                original.addSuppressed(e);
                synchronized (ledger) {
                    stranded.put(id, e.getClass().getSimpleName() + ": " + e.getMessage());
                }
            }
        }
    }

    @Override
    public List<RuleId> armed() {
        synchronized (ledger) {
            List<RuleId> ids = new ArrayList<>(live.keySet());
            ids.addAll(stranded.keySet());
            return List.copyOf(ids);
        }
    }

    /**
     * Linearizable with {@link #arm}: an arm that was in flight when disarmAll began is waited for (at most
     * the wait), so it is either disarmed with the rest or, if it could not finish in time, reported
     * as residual, and never silently missed. An arm that begins after disarmAll began is after it.
     */
    @Override
    public DisarmReport disarmAll() {
        Map<RuleId, String> residual = new LinkedHashMap<>();
        Map<RuleId, Long> inFlight;
        synchronized (ledger) {
            inFlight = new LinkedHashMap<>(arming);
        }
        if (!inFlight.isEmpty()) {
            awaitArms(inFlight, residual);
        }
        List<Handle> handles;
        Map<RuleId, String> leftovers;
        synchronized (ledger) {
            handles = new ArrayList<>(live.values());
            leftovers = new LinkedHashMap<>(stranded);
        }
        List<RuleId> disarmed = new ArrayList<>();
        for (int i = handles.size() - 1; i >= 0; i--) {
            Handle handle = handles.get(i);
            try {
                handle.disarm();
                disarmed.add(handle.id());
            } catch (RuntimeException e) {
                residual.put(handle.id(), e.getClass().getSimpleName() + ": " + e.getMessage());
            }
        }
        for (RuleId id : leftovers.keySet()) {
            try {
                Disarming.toAbsence(session.faults(), id);
                synchronized (ledger) {
                    stranded.remove(id);
                }
                disarmed.add(id);
            } catch (RuntimeException e) {
                residual.put(id, e.getClass().getSimpleName() + ": " + e.getMessage());
            }
        }
        return new DisarmReport(disarmed, residual);
    }

    /** Waits for the arms that were in flight, bounded; those still in flight afterwards go to {@code residual}. */
    private void awaitArms(Map<RuleId, Long> inFlight, Map<RuleId, String> residual) {
        long limit;
        try {
            limit = Math.addExact(time.nanoTime(), resetWait.toNanos());
        } catch (ArithmeticException tooLong) {
            limit = Long.MAX_VALUE;
        }
        boolean interrupted = false;
        synchronized (ledger) {
            while (true) {
                inFlight.entrySet().removeIf(e -> !e.getValue().equals(arming.get(e.getKey())));
                long remaining = limit - time.nanoTime();
                if (inFlight.isEmpty() || remaining <= 0 || interrupted) {
                    break;
                }
                try {
                    time.waitUntil(ledger, limit);
                } catch (InterruptedException e) {
                    interrupted = true;
                }
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
        for (RuleId id : inFlight.keySet()) {
            residual.put(id, "an arm of this rule was still in flight when disarmAll gave up waiting ("
                    + (interrupted ? "interrupted" : resetWait) + "); it is reported by armed() once it lands");
        }
    }

    private final class Handle implements FaultHandle, Flow.Subscriber<ScenarioEvent> {
        private final RuleId id;
        private final boolean acts;
        private final boolean requestHold;
        private final boolean responseHold;
        private final java.util.Set<HoldId> withheldHolds = new java.util.HashSet<>();
        /**
         * The FaultApplied events this handle has seen for its rule. A hold resolution or a withholding is this arming's only
         * when it is caused by one of them: the rule id alone cannot tell the arming that made a hold from a later arming of the
         * same id, so an event whose cause is unknown or not ours is never attributed (fail closed).
         */
        private final java.util.Set<studio.goodlabs.kafka.kestrel.domain.event.EventId> appliedEvents = new java.util.HashSet<>();
        private final ReentrantLock operation = new ReentrantLock();
        private ScenarioEvent firstResolved;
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
        private OptionalLong failureRequested = OptionalLong.empty();
        private boolean streamCompleted;
        private boolean released;

        /** Whether no arming of this rule id was acknowledged before this one through this lifecycle. */
        private final boolean firstArming;
        /** This arming's generation, learned from its own RuleArmed (the first event of its stream), if the backend stamps it. */
        private OptionalLong generation = OptionalLong.empty();

        Handle(FaultRule rule, ArmedRule armed, boolean firstArming) {
            this.firstArming = firstArming;
            this.id = rule.id();
            this.acts = !(rule.action() instanceof RuleAction.Observe);
            this.requestHold = rule.action() instanceof RuleAction.HoldRequest;
            this.responseHold = rule.action() instanceof RuleAction.WithholdResponse;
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
            return await(timeout, Wanted.MATCH);
        }

        @Override
        public FaultWait waitFired(Duration timeout) {
            return await(timeout, acts ? Wanted.APPLIED : Wanted.MATCH);
        }

        private void requireHold() {
            if (!requestHold && !responseHold) {
                throw new IllegalStateException("rule " + id + " is not a hold rule: only HoldRequest and "
                        + "WithholdResponse rules have a hold to release or to wait for");
            }
        }

        @Override
        public FaultWait waitResolved(Duration timeout) {
            requireHold();
            return await(timeout, Wanted.RESOLVED);
        }

        @Override
        public List<HoldOutcome> release() {
            requireHold();
            // A handle is the lifetime of one arming. Once it was disarmed it asks the backend for nothing: the backend
            // resolves a release by rule id, and the same id may by now be armed again, so a release from here could
            // reach the holds of that later arming. The check and the backend call are one step against disarm (the
            // operation gate): a disarm of this handle waits for a release in flight, so the id cannot be armed again
            // while this release is inside the backend. The gate is per handle and is not the lock that event delivery
            // takes, so a slow backend call never stops the handle from reading the trace.
            operation.lock();
            try {
                lock.lock();
                try {
                    if (released) {
                        throw new IllegalStateException("rule " + id + " was disarmed through this handle: a release is "
                                + "made through the handle of the arming that holds, and what this arming held ends "
                                + "with its connection or the session");
                    }
                } finally {
                    lock.unlock();
                }
                // A mutating call: what the backend answers is the established outcome, and a failure that does not say
                // whether it took effect stays the typed Unresolved the port raises. Nothing is retried here.
                return session.faults().release(id);
            } finally {
                operation.unlock();
            }
        }

        private enum Wanted {
            MATCH,
            APPLIED,
            RESOLVED
        }

        private FaultWait await(Duration timeout, Wanted wanted) {
            Objects.requireNonNull(timeout, "timeout");
            if (timeout.isZero() || timeout.isNegative()) {
                throw new IllegalArgumentException("a wait needs a positive bound: " + timeout);
            }
            requireObservation();
            requireEvent(wanted == Wanted.RESOLVED
                    ? (requestHold ? ObservationCapabilities.REQUEST_HOLD_RESOLVED : ObservationCapabilities.RESPONSE_RELEASED)
                    : wanted == Wanted.APPLIED ? ObservationCapabilities.FAULT_APPLIED : ObservationCapabilities.RULE_MATCHED);
            long limit;
            try {
                limit = Math.addExact(time.nanoTime(), timeout.toNanos());
            } catch (ArithmeticException tooLong) {
                limit = Long.MAX_VALUE;
            }
            lock.lock();
            try {
                while (true) {
                    ScenarioEvent event = wanted == Wanted.RESOLVED
                            ? firstResolved
                            : wanted == Wanted.APPLIED ? firstApplied : firstMatch;
                    if (event != null) {
                        return new FaultWait.Fired(event);
                    }
                    if (failure != null) {
                        return new FaultWait.ObservationFailed(
                                failure,
                                failureRequested,
                                failure instanceof BackendError.ObservationLost lost
                                        ? OptionalLong.of(lost.oldestRetained())
                                        : OptionalLong.empty());
                    }
                    if (released || streamCompleted) {
                        // This handle stopped listening; a fire it did not see is not evidence of absence.
                        return new FaultWait.Released();
                    }
                    long remaining = limit - time.nanoTime();
                    if (remaining <= 0) {
                        return new FaultWait.TimedOut(timeout, hits);
                    }
                    try {
                        time.awaitUntil(lock, changed, limit);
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
            operation.lock(); // after a release in flight, never beside it (see release())
            try {
                lock.lock();
                try {
                    if (released) {
                        return;
                    }
                } finally {
                    lock.unlock();
                }
                Disarming.toAbsence(session.faults(), id);
                synchronized (ledger) {
                    live.remove(id, this);
                }
                stopListening();
            } finally {
                operation.unlock();
            }
        }

        /** Marks the handle released and cancels its subscription. */
        void stopListening() {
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
                    failureRequested = OptionalLong.of(expected);
                    toCancel = subscription;
                } else {
                    expected++;
                    more = ++consumed % (BATCH / 2) == 0;
                    if (event instanceof ScenarioEvent.RuleArmed armedEvent && armedEvent.ruleId().equals(id)
                            && armedEvent.sequence() == cursor.orElse(-1)) {
                        generation = armedEvent.arming();
                    } else if (event instanceof ScenarioEvent.RuleMatched matched && ours(matched.ruleId(), matched.arming())) {
                        hits++;
                        if (firstMatch == null) {
                            firstMatch = event;
                        }
                    } else if (event instanceof ScenarioEvent.FaultApplied fault && ours(fault.ruleId(), fault.arming())) {
                        applied++;
                        appliedEvents.add(fault.eventId());
                        if (firstApplied == null) {
                            firstApplied = event;
                        }
                    } else if (event instanceof ScenarioEvent.RequestHoldResolved resolved
                            && ours(resolved.ruleId(), resolved.arming())
                            && resolved.causedBy().map(appliedEvents::contains).orElse(false)) {
                        if (firstResolved == null) {
                            firstResolved = event;
                        }
                    } else if (event instanceof ScenarioEvent.ResponseWithheld withheld
                            && ours(withheld.ruleId(), withheld.arming())
                            && withheld.causedBy().map(appliedEvents::contains).orElse(false)) {
                        withheldHolds.add(withheld.holdId());
                    } else if (event instanceof ScenarioEvent.ResponseReleased freed && withheldHolds.contains(freed.holdId())) {
                        if (firstResolved == null) {
                            firstResolved = event;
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

        /**
         * Whether an event of {@code rule} stamped with {@code stamp} belongs to this arming. A backend that stamps the
         * arming is attributed by (rule id, generation), never by the rule id alone: an event of another generation, or one
         * with no generation where this arming's is known, is not ours. A backend that stamps nothing is attributed by rule
         * id only while this arming is the first of its id through this lifecycle (no earlier arming can have an event
         * to confuse); otherwise nothing can prove whose an event is, and it is never counted (fail closed). Call with
         * {@code lock} held.
         */
        private boolean ours(RuleId rule, OptionalLong stamp) {
            if (!rule.equals(id)) {
                return false;
            }
            if (generation.isPresent()) {
                return stamp.isPresent() && stamp.getAsLong() == generation.getAsLong();
            }
            return stamp.isEmpty() && firstArming;
        }

        @Override
        public void onError(Throwable error) {
            lock.lock();
            try {
                if (failure == null) {
                    failure = error;
                    failureRequested = error instanceof BackendError.ObservationLost lost
                            ? OptionalLong.of(lost.requested())
                            : OptionalLong.of(expected);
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
