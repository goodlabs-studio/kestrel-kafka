// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.determinism;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.PriorityQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import studio.goodlabs.kafka.kestrel.application.service.TimeSource;

/**
 * Time that moves only when a test says so, for one execution environment. Nothing here is global: two instances share
 * nothing, and a component given one sees only the time its owner gave it.
 *
 * <ul>
 *   <li>{@link #advance(Duration)} runs scheduled work at the logical time it was scheduled for, in deadline order,
 *       including work that earlier work schedules inside the same window; the clock is never moved to the target
 *       first. At equal deadlines callbacks precede timeout wakes, then registration order within each class.
 *       A callback scheduling another callback for now joins that same callback phase. This orders clock actions,
 *       not foreign thread execution or asynchronous delivery.
 *   <li>Threads blocked in {@link #awaitUntil} or {@link #waitUntil} are woken when their deadline is reached, and
 *       {@code advance} does not go on until each has returned from its wait. That is a guarantee about the wait only:
 *       what the thread does next is ordered by whatever the test synchronizes on, not by this class.
 *   <li>A runaway (work that reschedules itself at no delay) fails the advance instead of hanging it.
 *   <li>{@link #outstanding()} and {@link #close()} report work that was scheduled and neither ran nor was cancelled.
 * </ul>
 *
 * Virtual time says nothing about thread scheduling. The one real-time bound here is the watchdog that stops a test
 * from hanging forever on a waiter that never resumes.
 */
public final class ManualTimeSource implements TimeSource, AutoCloseable {

    /** What a test sees of work it scheduled. */
    public interface Handle {
        /** True if the work had not run and now never will. */
        boolean cancel();

        boolean isDone();
    }

    private static final long ORIGIN_NANOS = 1_000_000_000_000L;
    private static final int DEFAULT_RUNAWAY_LIMIT = 100_000;
    private static final Duration WATCHDOG = Duration.ofSeconds(30);

    private final ReentrantLock guard = new ReentrantLock();
    private final java.util.concurrent.locks.Condition waiterChanged = guard.newCondition();
    private final PriorityQueue<Timer> queue = new PriorityQueue<>();
    private final Instant epoch;
    private final int runawayLimit;
    private record Listener(Runnable notifyChange, ExecutionReadiness readiness) {}
    private final java.util.concurrent.atomic.AtomicReference<Listener> changeListener = new java.util.concurrent.atomic.AtomicReference<>();

    /** The one driver's notification subscription; closing it detaches the listener. */
    @FunctionalInterface
    public interface ChangeSubscription extends AutoCloseable {
        @Override void close();
    }

    /**
     * Observe timer-queue and manual advancement-ownership changes. The listener must only signal readiness:
     * it must not perform blocking work, throw, evaluate predicates or call back into the clock. It may run under the clock guard.
     */
    public ChangeSubscription observeChanges(Runnable listener) {
        return observeChanges(listener, ExecutionReadiness.NONE);
    }

    /** Bind clock notifications and engine readiness to the same detachable owner. */
    public ChangeSubscription observeChanges(Runnable listener, ExecutionReadiness readiness) {
        Listener registered = new Listener(java.util.Objects.requireNonNull(listener), java.util.Objects.requireNonNull(readiness));
        if (!changeListener.compareAndSet(null, registered)) {
            throw new IllegalStateException("a clock already has a change listener");
        }
        return () -> changeListener.compareAndSet(registered, null);
    }

    @Override public ExecutionReadiness executionReadiness() {
        Listener listener = changeListener.get();
        return listener == null ? ExecutionReadiness.NONE : listener.readiness();
    }

    private void signalChange() {
        Listener listener = changeListener.get();
        if (listener != null) listener.notifyChange().run();
    }

    private long now = ORIGIN_NANOS;
    private long sequence;
    private int waiting;

    public ManualTimeSource() {
        this(Instant.parse("2030-01-01T00:00:00Z"), DEFAULT_RUNAWAY_LIMIT);
    }

    public ManualTimeSource(Instant epoch, int runawayLimit) {
        this.epoch = epoch;
        this.runawayLimit = runawayLimit;
    }

    @Override
    public long nanoTime() {
        guard.lock();
        try {
            return now;
        } finally {
            guard.unlock();
        }
    }

    /** A wall clock that reads the epoch plus the virtual time that has passed. */
    public Clock clock() {
        return new Clock() {
            @Override
            public ZoneId getZone() {
                return ZoneOffset.UTC;
            }

            @Override
            public Clock withZone(ZoneId zone) {
                return this;
            }

            @Override
            public Instant instant() {
                return epoch.plusNanos(nanoTime() - ORIGIN_NANOS);
            }
        };
    }

    /** Schedules {@code task} to run on the advancing thread when the clock reaches now + {@code delay}. */
    public Handle schedule(Duration delay, String label, Runnable task) {
        if (delay.isNegative()) {
            throw new IllegalArgumentException("a delay is not negative: " + delay);
        }
        guard.lock();
        try {
            Timer timer = new Timer(Math.addExact(now, delay.toNanos()), sequence++, label, task);
            queue.add(timer);
            signalChange();
            return timer;
        } finally {
            guard.unlock();
        }
    }

    /** Runs what is due at the current time, without moving the clock. */
    public void runDue() {
        advance(Duration.ZERO);
    }

    /**
     * Who is inside an advance, and whether it advances as a driver. One value, published and withdrawn atomically, so that owning
     * advancement and being a driver can never disagree: there is no separate registration to leave behind when an advance is refused,
     * fails, or is entered recursively. Advancement has exactly one owner at a time.
     */
    private record Owner(Thread thread, boolean driver) {}

    private final java.util.concurrent.atomic.AtomicReference<Owner> advancer = new java.util.concurrent.atomic.AtomicReference<>();

    /**
     * Moves the clock forward by {@code by}, running work at its own deadline.
     *
     * <p>One thread advances at a time, and a scheduled task does not advance the clock it runs on. Two advances that overlap
     * would each move the clock past the other's deadlines, so work scheduled for one second could observe six. That is a
     * misuse of the scheduler, not something to serialize silently: it fails at once, naming both threads.
     */
    public void advance(Duration by) {
        advance(by, false);
    }

    /**
     * Moves the clock forward as {@link #advance} does, for a harness that moves the clock to the next deadline only because nothing
     * else can (see {@code LogicalDeadlineDriver}). The difference is only what happens to the test's own advance that arrives while
     * this one is finishing: the woken waiter can return from its wait, and go on to advance the clock itself, before this call has
     * returned. That is not two owners advancing at once, it is the end of one advance, so the test's advance waits for it. Two
     * test advances, or a driver's advance while a test advances, are still refused.
     */
    public void advanceAsDriver(Duration by) {
        advance(by, true);
    }

    /** {@link #advanceToNextDeadlineIf} with nothing to re-validate. */
    public boolean advanceToNextDeadlineAsDriver() {
        return advanceToNextDeadlineIf(() -> true);
    }

    /**
     * Moves the clock to exactly the next deadline (of scheduled work or of a timed wait) and no further, for a harness that does so
     * only because nothing else can (see {@code LogicalDeadlineDriver}); false, moving nothing, if there is no deadline or if
     * {@code stillWarranted} no longer holds.
     *
     * <p>The condition is evaluated, the deadline read and the clock moved while this call owns advancement, so no other advance can
     * come between them, and the harness's decision to move is re-validated at the last point at which it can be: a decision taken
     * before ownership was won (the run was quiescent a moment ago) is not the same as one that holds now. The deadline is read under
     * the same ownership, so it cannot go stale between the reading and the move, as a duration computed beforehand from
     * {@link #nextDeadline()} and {@link #nanoTime()} could. Like {@link #advanceAsDriver}, a test's own advance that arrives while this
     * one is finishing waits for it.
     */
    public boolean advanceToNextDeadlineIf(java.util.function.BooleanSupplier stillWarranted) {
        return advanceToNextDeadlineIf(stillWarranted, commit -> { commit.run(); return true; });
    }

    /**
     * Commit a driver move with a readiness owner. The gate receives only the clock move and must invoke it
     * exactly once on success, never on rejection, while holding its readiness lock. It must not call the clock,
     * evaluate foreign predicates or block. Lock order is clock guard then readiness; callbacks execute outside both.
     */
    public boolean advanceToNextDeadlineIf(java.util.function.BooleanSupplier stillWarranted,
            java.util.function.Predicate<Runnable> commitGate) {
        Owner mine = acquire(true);
        try {
            if (!stillWarranted.getAsBoolean()) return false;
            guard.lock();
            try {
                java.util.OptionalLong next = queue.stream().filter(t -> !t.cancelled && !t.done)
                        .mapToLong(t -> t.deadline).min();
                if (next.isEmpty()) return false;
                // Selecting a deadline and making it current are one queue transaction.
                if (!commitGate.test(() -> now = Math.max(now, next.getAsLong()))) return false;
            } finally {
                guard.unlock();
            }
            advanceOwned(Duration.ZERO);
            return true;
        } finally {
            advancer.compareAndSet(mine, null);
            signalChange();
        }
    }

    private void advance(Duration by, boolean asDriver) {
        if (by.isNegative()) {
            throw new IllegalArgumentException("time does not run backwards: " + by);
        }
        Owner mine = acquire(asDriver);
        try {
            advanceOwned(by);
        } finally {
            advancer.compareAndSet(mine, null);
            signalChange();
        }
    }

    /**
     * Takes ownership of advancement, or fails naming both threads. A test's own advance that finds a driver finishing its advance waits
     * for it, bounded like every other wait here (a driver whose advance cannot end is reported, not waited for forever); a driver, or
     * any advance that finds a test's advance, is refused at once. A refused call has registered nothing.
     */
    private Owner acquire(boolean asDriver) {
        Thread self = Thread.currentThread();
        Owner mine = new Owner(self, asDriver);
        Owner owner = advancer.compareAndExchange(null, mine);
        long giveUp = System.nanoTime() + WATCHDOG.toNanos();
        while (owner != null && !asDriver && owner.thread() != self && owner.driver()) {
            if (System.nanoTime() - giveUp > 0) {
                throw new IllegalStateException("the clock is still being advanced by the driver " + owner.thread().getName() + " after "
                        + WATCHDOG + " of real time; " + self.getName() + " cannot advance it. Advancement has one owner.");
            }
            java.util.concurrent.locks.LockSupport.parkNanos(20_000);
            owner = advancer.compareAndExchange(null, mine);
        }
        if (owner != null) {
            throw new IllegalStateException("the clock is already being advanced by " + owner.thread().getName()
                    + (owner.thread() == self ? " (a scheduled task advanced the clock it runs on)" : "")
                    + "; " + self.getName() + " cannot advance it at the same time. Advancement has one owner.");
        }
        return mine;
    }

    private void advanceOwned(Duration by) {
        long target;
        guard.lock();
        try {
            target = Math.addExact(now, by.toNanos());
        } finally {
            guard.unlock();
        }
        List<Throwable> failures = new ArrayList<>();
        int ran = 0;
        while (true) {
            Timer next;
            guard.lock();
            try {
                next = queue.peek();
                while (next != null && next.cancelled) {
                    queue.poll();
                    next = queue.peek();
                }
                if (next == null || next.deadline > target) {
                    now = Math.max(now, target);
                    break;
                }
                if (ran == runawayLimit) {
                    throw new IllegalStateException("runaway scheduling: more than " + runawayLimit
                            + " tasks in one advance, the next was '" + next.label + "'");
                }
                queue.poll();
                now = Math.max(now, next.deadline);
                next.started = true;
            } finally {
                guard.unlock();
            }
            ran++;
            try {
                next.task.run();
            } catch (Throwable t) {
                failures.add(t);
            } finally {
                guard.lock();
                try { next.done = true; }
                finally { guard.unlock(); }
            }
        }
        if (!failures.isEmpty()) {
            IllegalStateException thrown = new IllegalStateException(
                    failures.size() + " scheduled task(s) failed during the advance; the first is the cause", failures.get(0));
            failures.stream().skip(1).forEach(thrown::addSuppressed);
            throw thrown;
        }
    }

    /**
     * The clock reading at which the earliest scheduled work or timed wait ends, if any. A test whose only actor is blocked on
     * something that only time can bring about moves the clock exactly there ({@code advance} to that reading), never in
     * arbitrary steps: time then passes the way it would if everything else were idle, and in no finer or coarser grain.
     */
    public java.util.OptionalLong nextDeadline() {
        guard.lock();
        try {
            return queue.stream().filter(t -> !t.cancelled && !t.done).mapToLong(t -> t.deadline).min();
        } finally {
            guard.unlock();
        }
    }

    /** The labels of work that is scheduled and has neither run nor been cancelled, and one entry per thread in a wait. */
    public List<String> outstanding() {
        guard.lock();
        try {
            List<String> labels = new ArrayList<>();
            for (Timer timer : queue) {
                if (!timer.cancelled && !timer.wait) {
                    labels.add(timer.label);
                }
            }
            for (int i = 0; i < waiting; i++) {
                labels.add("a thread waiting on this time source");
            }
            return labels;
        } finally {
            guard.unlock();
        }
    }

    /**
     * Returns once at least {@code count} threads are inside a timed wait on this time source. That is a state of the system,
     * not a duration: a test that must advance time only after a thread is blocked waits for exactly that, instead of a sleep
     * that hopes the thread got there. The only time bound is a real-time watchdog, which fails the test rather than hanging it.
     */
    public void awaitWaiters(int count) throws InterruptedException {
        long left = WATCHDOG.toNanos();
        guard.lock();
        try {
            while (waiting < count) {
                if (left <= 0) {
                    throw new AssertionError("fewer than " + count + " threads were waiting on this time source within "
                            + WATCHDOG + " of real time; waiting: " + waiting);
                }
                left = waiterChanged.awaitNanos(left);
            }
        } finally {
            guard.unlock();
        }
    }

    /**
     * Returns once a thread is inside a timed wait that ends at exactly {@code deadlineNanos} on this time source's clock. It
     * identifies one particular wait, so a test that asserts "still waiting for its deadline" cannot be satisfied by some other
     * wait of the same thread or by cleanup that follows a wrong, early expiry. Bounded only by the real-time watchdog.
     */
    public void awaitWaiterWithDeadline(long deadlineNanos) throws InterruptedException {
        long left = WATCHDOG.toNanos();
        guard.lock();
        try {
            while (queue.stream().noneMatch(t -> t.wait && !t.cancelled && !t.done && t.deadline == deadlineNanos)) {
                if (left <= 0) {
                    throw new AssertionError("no thread was waiting until " + (deadlineNanos - nowOrigin()) + " ns after the origin within "
                            + WATCHDOG + " of real time; waiting until: " + waitDeadlines());
                }
                left = waiterChanged.awaitNanos(left);
            }
        } finally {
            guard.unlock();
        }
    }

    private long nowOrigin() {
        return ORIGIN_NANOS;
    }

    private List<Long> waitDeadlines() {
        List<Long> deadlines = new ArrayList<>();
        for (Timer timer : queue) {
            if (timer.wait && !timer.cancelled && !timer.done) {
                deadlines.add(timer.deadline - ORIGIN_NANOS);
            }
        }
        return deadlines;
    }

    public void assertNoOutstandingWork() {
        List<String> left = outstanding();
        if (!left.isEmpty()) {
            throw new AssertionError("work outstanding at the end of the test: " + left);
        }
    }

    @Override
    public void close() {
        assertNoOutstandingWork();
    }

    @Override
    public void awaitUntil(Lock lock, Condition condition, long deadlineNanos, WaitBoundary boundary) throws InterruptedException {
        Waiter waiter = new Waiter();
        Timer timer = register(deadlineNanos, () -> {
            lock.lock();
            try {
                condition.signalAll();
            } finally {
                lock.unlock();
            }
            waiter.awaitResumed();
        });
        if (timer == null) {
            return; // the deadline had already been reached when the wait was entered
        }
        try {
            boundary.parked();
            try {
                condition.await();
            } finally {
                boundary.resumed();
            }
        } finally {
            leave(timer, waiter);
        }
    }

    @Override
    public void waitUntil(Object monitor, long deadlineNanos, WaitBoundary boundary) throws InterruptedException {
        Waiter waiter = new Waiter();
        Timer timer = register(deadlineNanos, () -> {
            synchronized (monitor) {
                monitor.notifyAll();
            }
            waiter.awaitResumed();
        });
        if (timer == null) {
            return;
        }
        try {
            boundary.parked();
            try {
                monitor.wait();
            } finally {
                boundary.resumed();
            }
        } finally {
            leave(timer, waiter);
        }
    }

    /**
     * Registers a wait that ends at the absolute {@code deadline}, or answers {@code null} when the clock has already reached it.
     * Both are decided under one lock with {@link #advance}, so a deadline the caller established is never moved later by time
     * that passed between the caller's computation and this registration.
     */
    private Timer register(long deadline, Runnable task) {
        guard.lock();
        try {
            if (deadline <= now) {
                return null;
            }
            Timer timer = new Timer(deadline, sequence++, "a timed wait", task);
            timer.wait = true;
            queue.add(timer);
            waiting++;
            waiterChanged.signalAll();
            signalChange();
            return timer;
        } finally {
            guard.unlock();
        }
    }

    private void leave(Timer timer, Waiter waiter) {
        guard.lock();
        try {
            timer.cancelled = true;
            queue.remove(timer);
            waiting--;
            waiterChanged.signalAll();
            signalChange();
        } finally {
            guard.unlock();
        }
        waiter.resumed.countDown();
    }

    private static final class Waiter {
        final CountDownLatch resumed = new CountDownLatch(1);

        void awaitResumed() {
            try {
                if (!resumed.await(WATCHDOG.toNanos(), TimeUnit.NANOSECONDS)) {
                    throw new IllegalStateException("a woken waiter did not resume within " + WATCHDOG + " of real time");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
        }
    }

    private final class Timer implements Comparable<Timer>, Handle {
        final long deadline;
        final long order;
        final String label;
        final Runnable task;
        boolean cancelled;
        boolean started;
        boolean done;
        boolean wait;

        Timer(long deadline, long order, String label, Runnable task) {
            this.deadline = deadline;
            this.order = order;
            this.label = label;
            this.task = task;
        }

        @Override
        public int compareTo(Timer other) {
            int byDeadline = Long.compare(deadline, other.deadline);
            if (byDeadline != 0) return byDeadline;
            int byPhase = Boolean.compare(wait, other.wait);
            return byPhase != 0 ? byPhase : Long.compare(order, other.order);
        }

        @Override
        public boolean cancel() {
            guard.lock();
            try {
                if (started || cancelled) {
                    return false;
                }
                cancelled = true;
                queue.remove(this);
                signalChange();
                return true;
            } finally {
                guard.unlock();
            }
        }

        @Override
        public boolean isDone() {
            guard.lock();
            try {
                return done;
            } finally {
                guard.unlock();
            }
        }
    }
}
