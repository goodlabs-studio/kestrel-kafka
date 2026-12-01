// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import studio.goodlabs.kafka.kestrel.application.service.TimeSource;

/**
 * The waits of a contract run whose release is an explicit condition, which a harness that must know every thread of the run is
 * blocked (see {@code LogicalDeadlineDriver} in the test fixtures) can ask about, instead of inferring it from thread states.
 *
 * <p>A thread's state says it is waiting; it cannot say that the thread has already been released. A thread that another thread
 * has just woken (a latch counted down, an event delivered to a probe it waits on) goes on reporting {@code WAITING} until the
 * scheduler runs it, however long that takes on a loaded machine, so a harness that read "everything is waiting" from states could
 * take a thread that is about to act for one that is blocked. A wait registered here is asked instead: it carries the condition that
 * releases it (the probe's own predicate, the latch having reached zero), and the harness evaluates it. A wait is blocked only if
 * its release condition does not hold and either a known mechanical park is committed or an opaque test wait is actually blocked.
 * A committed park has no caller work left before blocking, so native scheduling cannot delay recognition of that state.
 * The moment the condition holds the actor counts as running, whether or not it has been scheduled yet. No elapsed time is used
 * to establish readiness.
 *
 * <p>Outside a run that a harness has opened (a contract run against a real backend, by a consumer) every method here does what
 * the plain construct does and records nothing. The thread group supplies the run context, but membership is explicit: register each actor before it starts.
 * The driver never discovers participants by enumerating a JVM thread group.
 */
public final class RunWaits implements AutoCloseable {

    private static final Map<ThreadGroup, RunWaits> RUNS = new ConcurrentHashMap<>();

    /** One registered wait: what releases it, and which wait it is (numbered in the order they were entered, so two are never the same). */
    private record Entry(BooleanSupplier released, long id, boolean committedPark) {}

    // Independent of the actor/clock locks: notification never evaluates predicates or calls the clock.
    private final Object readiness = new Object();
    private long readinessGeneration;

    void readinessChanged() { changeReadiness(() -> {}); }

    /** Publish a controlled state transition and invalidate decisions atomically. No clock calls or foreign code. */
    void changeReadiness(Runnable transition) {
        synchronized (readiness) {
            transition.run();
            readinessGeneration++;
            readiness.notifyAll();
        }
    }

    /** The clock owns its queue guard when calling this; only the actual clock write runs under readiness. */
    boolean commitIfGeneration(long expected, Runnable clockMove) {
        synchronized (readiness) {
            if (readinessGeneration != expected) return false;
            clockMove.run();
            return true;
        }
    }

    long readinessGeneration() {
        synchronized (readiness) { return readinessGeneration; }
    }

    /** A transition between evaluation and parking must not be lost. Timeout is only a fallback for foreign primitives. */
    boolean awaitReadinessChange(long observed, long fallbackMillis) throws InterruptedException {
        long started = System.nanoTime();
        long budget = TimeUnit.MILLISECONDS.toNanos(fallbackMillis);
        synchronized (readiness) {
            while (readinessGeneration == observed) {
                long remaining = budget - (System.nanoTime() - started);
                if (remaining <= 0) return false;
                TimeUnit.NANOSECONDS.timedWait(readiness, remaining);
            }
            return true;
        }
    }

    private final ThreadGroup group;
    private final Set<Thread> actors = new LinkedHashSet<>();
    private boolean closed;
    // Engine actors explicitly publish body exit; actual JVM death is still checked by teardown.
    private final Set<Thread> exited = new LinkedHashSet<>();

    synchronized boolean bodyExited(Thread actor) { return exited.contains(actor); }

    TimeSource.ExecutionReadiness executionReadiness() {
        return new TimeSource.ExecutionReadiness() {
            @Override public void register(List<Thread> batch) {
                requireActor(Thread.currentThread());
                synchronized (RunWaits.this) {
                    if (new java.util.HashSet<>(batch).size() != batch.size()) throw new IllegalStateException("duplicate actor in batch");
                    for (Thread actor : batch) validateRegistration(actor);
                    for (Thread actor : batch) RunWaits.this.register(actor);
                }
            }
            @Override public void exited(Thread actor) {
                synchronized (RunWaits.this) { changeReadiness(() -> exited.add(actor)); }
            }
            @Override public void startFailed(Thread actor) {
                synchronized (RunWaits.this) { changeReadiness(() -> actors.remove(actor)); }
            }
            @Override public void actorFailed(Throwable failure) { noteInfrastructureFailure(failure); }
            @Override public void transition(Runnable publish) { changeReadiness(publish); }
            @Override public TimeSource.WaitBoundary boundary(BooleanSupplier released) {
                requireActor(Thread.currentThread());
                return RunWaits.boundary(released, true);
            }
        };
    }
    private final java.util.concurrent.atomic.AtomicReference<Throwable> infrastructureFailure = new java.util.concurrent.atomic.AtomicReference<>();
    private final Map<Thread, Entry> waiting = new ConcurrentHashMap<>();
    private final java.util.concurrent.atomic.AtomicLong registrations = new java.util.concurrent.atomic.AtomicLong();

    private RunWaits(ThreadGroup group) {
        this.group = group;
    }

    /** Opens an explicit actor registry; the group locates its context but never confers ownership. */
    public static RunWaits open(ThreadGroup run) {
        // A failed run retains its sealed context until surviving actors stop, so they cannot fall back to unmanaged launches.
        RUNS.entrySet().removeIf(entry -> entry.getValue().closedAndStopped());
        RunWaits waits = new RunWaits(run);
        if (RUNS.putIfAbsent(run, waits) != null) {
            throw new IllegalStateException("the run of " + run.getName() + " is already open");
        }
        return waits;
    }

    @Override
    public synchronized void close() {
        changeReadiness(() -> {
            closed = true;
            waiting.clear();
        });
        if (closedAndStopped()) RUNS.remove(group, this);
    }

    private synchronized boolean closedAndStopped() {
        return closed && actors.stream().noneMatch(Thread::isAlive);
    }

    /** Register a NEW actor before it can execute. Used also by the double's delivery thread factory. */
    private void validateRegistration(Thread actor) {
        if (closed || !inGroup(actor) || actor.getState() != Thread.State.NEW || actors.contains(actor)) {
            throw new IllegalStateException("cannot register actor " + actor.getName() + " in " + group.getName());
        }
    }

    synchronized void register(Thread actor) {
        validateRegistration(actor);
        changeReadiness(() -> actors.add(actor));
        Thread.UncaughtExceptionHandler previous = actor.getUncaughtExceptionHandler();
        actor.setUncaughtExceptionHandler((thread, failure) -> {
            noteInfrastructureFailure(failure);
            if (previous != null) previous.uncaughtException(thread, failure);
        });
    }

    /** Start a registered root or auxiliary actor, including when invoked from outside the run. */
    public synchronized void start(Thread actor) {
        register(actor);
        try {
            actor.start();
        } catch (RuntimeException | Error e) {
            changeReadiness(() -> actors.remove(actor));
            throw e;
        } finally {
            readinessChanged();
        }
    }

    /** Launch a contract actor. It is registered before it can act. Outside a logical run, use a normal daemon thread. */
    public static Thread fork(String name, Runnable body) {
        RunWaits run = current();
        Thread actor = new Thread(() -> {
            try { body.run(); }
            catch (RuntimeException | Error failure) {
                if (run != null) run.noteInfrastructureFailure(failure);
                throw failure;
            } finally {
                if (run != null) {
                    synchronized (run) { run.changeReadiness(() -> run.exited.add(Thread.currentThread())); }
                }
            }
        }, name);
        actor.setDaemon(true);
        startActor(actor);
        return actor;
    }

    /** Start a child of the current run; outside a logical run, use the ordinary thread operation. */
    static void startActor(Thread actor) {
        RunWaits run = current();
        if (run == null) {
            actor.start();
        } else {
            run.requireActor(Thread.currentThread());
            run.start(actor);
        }
    }

    /** A complete snapshot of the explicitly registered actors, including not-yet-started and terminated actors. */
    synchronized List<Thread> actors() {
        return List.copyOf(actors);
    }

    /** Interrupt owned actors if the harness itself cannot finish. */
    void interruptActors() {
        List<Thread> owned;
        synchronized (this) {
            changeReadiness(() -> closed = true);
            owned = actors();
        }
        for (Thread actor : owned) {
            if (actor != Thread.currentThread() && actor.isAlive()) actor.interrupt();
        }
    }

    private void requireActor(Thread actor) {
        if (!owns(actor)) {
            IllegalStateException failure = new IllegalStateException("unregistered actor " + actor.getName() + " in " + group.getName());
            noteInfrastructureFailure(failure);
            throw failure;
        }
    }

    void noteInfrastructureFailure(Throwable failure) {
        changeReadiness(() -> infrastructureFailure.compareAndSet(null, failure));
    }

    Throwable infrastructureFailure() { return infrastructureFailure.get(); }

    /** Preserve infrastructure classification even when a contract or a child catches the exception. */
    static void noteWatchdog(ObservationProbe.WatchdogExpired failure) {
        RunWaits run = current();
        if (run != null) run.noteInfrastructureFailure(failure);
    }

    /** Join a known actor, with a real watchdog rather than an unregistered wait or a stack inspection. */
    public static void join(Thread actor, long millis) throws InterruptedException {
        RunWaits run = current();
        if (run == null) {
            actor.join(millis);
            return;
        }
        run.requireActor(actor);
        if (actor == Thread.currentThread() || actor.getState() == Thread.State.NEW) {
            IllegalStateException failure = new IllegalStateException("cannot join an unstarted or current actor: " + actor.getName());
            run.noteInfrastructureFailure(failure);
            throw failure;
        }
        if (millis <= 0) throw new IllegalArgumentException("a logical run requires a positive join watchdog");
        Thread self = Thread.currentThread();
        long expires = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(millis);
        committedWait(() -> run.bodyExited(actor) || !actor.isAlive() || self.isInterrupted() || System.nanoTime() - expires >= 0, () -> {
            actor.join(millis);
            return null;
        });
        if (actor.isAlive()) {
            throw new ObservationProbe.WatchdogExpired("actor " + actor.getName() + " did not terminate within " + millis + " ms");
        }
    }

    /** A run-owned gate: countdown and its readiness notification are one transaction. */
    public static final class Gate {
        private final RunWaits owner = current();
        private final CountDownLatch latch;

        public Gate(int count) { latch = new CountDownLatch(count); }

        public void countDown() {
            if (owner == null) {
                latch.countDown();
            } else {
                owner.requireActor(Thread.currentThread());
                owner.changeReadiness(latch::countDown);
            }
        }
    }

    public static void await(Gate gate) throws InterruptedException {
        requireGateOwner(gate);
        await(gate.latch);
    }

    public static boolean await(Gate gate, long timeout, TimeUnit unit) throws InterruptedException {
        requireGateOwner(gate);
        return await(gate.latch, timeout, unit);
    }

    private static void requireGateOwner(Gate gate) {
        RunWaits run = current();
        if (gate.owner == run) return;
        IllegalStateException failure = new IllegalStateException("gate belongs to another run");
        if (run != null) run.noteInfrastructureFailure(failure);
        if (gate.owner != null) gate.owner.noteInfrastructureFailure(failure);
        throw failure;
    }

    /** A future completed by its registered owner actor, with an explicit readiness notification. */
    public static final class Task<T> extends FutureTask<T> {
        private final RunWaits owner = current();

        public Task(java.util.concurrent.Callable<T> body) { super(body); }

        @Override public void run() {
            if (owner != null) owner.requireActor(Thread.currentThread());
            super.run();
        }

        @Override public boolean cancel(boolean interrupt) {
            if (owner != null) owner.requireActor(Thread.currentThread());
            return super.cancel(interrupt);
        }

        @Override protected void done() { if (owner != null) owner.readinessChanged(); }
    }

    /** A future's completion is the release condition; expiry in a logical run is infrastructure failure. */
    public static <T> T get(Future<T> future, long timeout, TimeUnit unit)
            throws InterruptedException, ExecutionException, TimeoutException {
        RunWaits run = current();
        if (run == null) return future.get(timeout, unit);
        Thread self = Thread.currentThread();
        long expires = System.nanoTime() + unit.toNanos(timeout);
        try {
            // Future.get declares two checked exceptions; preserve them at the public boundary.
            BooleanSupplier released = () -> future.isDone() || self.isInterrupted() || System.nanoTime() - expires >= 0;
            if (future instanceof Task<?> task) run.requirePrimitive(task.owner == run, "task belongs to another run");
            // A foreign implementation or subclass may execute arbitrary code in get/isDone.
            run.requirePrimitive(future.getClass() == FutureTask.class || future.getClass() == CompletableFuture.class || future.getClass() == Task.class,
                    "unsupported future implementation: " + future.getClass().getName());
            return RunWaits.<T, Exception>committedWait(released, () -> future.get(timeout, unit));
        } catch (TimeoutException e) {
            throw new ObservationProbe.WatchdogExpired("a future of the run did not complete within " + timeout + " " + unit);
        } catch (InterruptedException | ExecutionException | RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new IllegalStateException("unexpected future failure", e);
        }
    }

    private void requirePrimitive(boolean supported, String detail) {
        if (!supported) {
            IllegalStateException failure = new IllegalStateException(detail);
            noteInfrastructureFailure(failure);
            throw failure;
        }
    }

    /** What a registered wait runs: the blocking call itself. */
    @FunctionalInterface
    interface Blocking<T, E extends Exception> {
        T run() throws E;
    }

    /**
     * Runs {@code body}, a blocking call, registered as a wait that is over when {@code released} holds. The condition must be safe to
     * evaluate from another thread and must not block (a volatile read, a count, a thread's liveness). The registration ends when the
     * body does, however it does. Package-private seam for adversarial tests of the driver's conservative fallback;
     * shared contracts must use the supported primitives instead.
     */
    static <T, E extends Exception> T waiting(BooleanSupplier released, Blocking<T, E> body) throws E {
        return registeredWait(released, body, false);
    }

    /** A known mechanical blocking operation, with no caller work between registration and the actual park. */
    private static <T, E extends Exception> T committedWait(BooleanSupplier released, Blocking<T, E> body) throws E {
        return registeredWait(released, body, true);
    }

    private static <T, E extends Exception> T registeredWait(BooleanSupplier released, Blocking<T, E> body,
            boolean committed) throws E {
        TimeSource.WaitBoundary boundary = boundary(released, committed);
        boundary.parked();
        try {
            return body.run();
        } finally {
            boundary.resumed();
        }
    }

    /** A clock installs its deadline before publishing this boundary, and withdraws it before returning to caller code. */
    static TimeSource.WaitBoundary parkBoundary(BooleanSupplier released) {
        return boundary(released, true);
    }

    private static TimeSource.WaitBoundary boundary(BooleanSupplier released, boolean committed) {
        RunWaits run = current();
        if (run == null) return TimeSource.WaitBoundary.NONE;
        Thread self = Thread.currentThread();
        run.requireActor(self);
        return new TimeSource.WaitBoundary() {
            private Entry mine;
            private Entry outer;

            @Override public void parked() {
                if (mine != null || Thread.currentThread() != self) throw new IllegalStateException("invalid wait entry");
                run.requireActor(self);
                run.changeReadiness(() -> {
                    mine = new Entry(released, run.registrations.incrementAndGet(), committed);
                    outer = run.waiting.put(self, mine);
                });
            }

            @Override public void resumed() {
                if (mine == null || Thread.currentThread() != self) throw new IllegalStateException("invalid wait exit");
                run.changeReadiness(() -> {
                    if (outer == null) {
                        run.waiting.remove(self, mine);
                    } else {
                        // Returning from a nested wait changes the readiness epoch.
                        run.waiting.put(self, new Entry(outer.released(), run.registrations.incrementAndGet(), outer.committedPark()));
                    }
                    mine = null;
                    outer = null;
                });
            }
        };
    }

    /**
     * {@link CountDownLatch#await(long, TimeUnit)}, registered with every way it can end: the latch reaching zero, the interruption of the
     * waiting thread, and the real-time expiry of the timeout. Inside a run that a harness has opened the timeout is the harness's
     * real-time watchdog on the test, never evidence about the backend: expiry is {@link ObservationProbe.WatchdogExpired}, an
     * infrastructure failure that is never counted as a contract assertion catching a flaw. Outside a run it is the plain
     * {@code await}, which says false.
     */
    public static boolean await(CountDownLatch latch, long timeout, TimeUnit unit) throws InterruptedException {
        RunWaits run = current();
        if (run == null) {
            return latch.await(timeout, unit);
        }
        Thread self = Thread.currentThread();
        long expires = System.nanoTime() + unit.toNanos(timeout);
        run.requirePrimitive(latch.getClass() == CountDownLatch.class, "unsupported latch implementation: " + latch.getClass().getName());
        boolean reached = committedWait(latchReleased(latch, self, expires), () -> latch.await(timeout, unit));
        if (!reached) {
            throw new ObservationProbe.WatchdogExpired("a latch of the run was not released within " + timeout + " " + unit
                    + " of real time: a bound of the harness on the test, never evidence about the backend");
        }
        return true;
    }

    /** {@link CountDownLatch#await()}, registered: released by the latch reaching zero or by the interruption of the waiting thread. */
    public static void await(CountDownLatch latch) throws InterruptedException {
        RunWaits run = current();
        if (run == null) {
            latch.await();
            return;
        }
        run.requirePrimitive(latch.getClass() == CountDownLatch.class, "unsupported latch implementation: " + latch.getClass().getName());
        Thread self = Thread.currentThread();
        committedWait(() -> latch.getCount() == 0 || self.isInterrupted(), () -> {
            latch.await();
            return null;
        });
    }

    /** Every way a timed latch wait ends: the latch reaches zero, the waiting thread is interrupted, or the real-time timeout expires. */
    static BooleanSupplier latchReleased(CountDownLatch latch, Thread waiter, long expiresNanos) {
        return () -> latch.getCount() == 0 || waiter.isInterrupted() || System.nanoTime() - expiresNanos >= 0;
    }

    /**
     * Looks at {@code thread}'s registered wait: empty if it is in none, otherwise whether it is over (its condition holds: it has been
     * released, whether or not it has run yet), which wait it is, and whether the answer is consistent. A condition that cannot be evaluated
     * counts as holding, which is the safe answer: the thread is taken for running.
     */
    public Optional<Look> look(Thread thread) {
        Entry entry = waiting.get(thread);
        if (entry == null) {
            return Optional.empty();
        }
        boolean released;
        try {
            released = thread.isInterrupted() || entry.released().getAsBoolean();
        } catch (RuntimeException e) {
            released = true;
        }
        // The release state and the identity come from the one entry; and if the thread left that wait while its condition was being
        // evaluated, the answer is not about the wait it is in now, and says so.
        return Optional.of(new Look(released, entry.id(), waiting.get(thread) == entry, entry.committedPark()));
    }

    /**
     * What a look at a registered wait found: whether it is over, whether the park is committed, which wait it is (a number never the same for two waits, so a thread that
     * was released, ran, and entered another wait between two looks is not mistaken for one that stayed blocked), and whether the thread was
     * still in that wait when the look ended.
     */
    public record Look(boolean released, long registration, boolean consistent, boolean committedPark) {}

    /** Membership is identity-based and requires registration, not just a matching thread group. */
    public synchronized boolean owns(Thread thread) {
        return !closed && actors.contains(thread);
    }

    private boolean inGroup(Thread thread) {
        for (ThreadGroup g = thread.getThreadGroup(); g != null; g = g.getParent()) {
            if (g == group) {
                return true;
            }
        }
        return false;
    }

    private static RunWaits current() {
        for (ThreadGroup group = Thread.currentThread().getThreadGroup(); group != null; group = group.getParent()) {
            RunWaits run = RUNS.get(group);
            if (run != null) {
                return run;
            }
        }
        return null;
    }
}
