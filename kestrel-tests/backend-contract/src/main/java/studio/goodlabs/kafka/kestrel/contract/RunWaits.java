// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

/**
 * The waits of a contract run whose release is an explicit condition, which a harness that must know every thread of the run is
 * blocked (see {@code LogicalDeadlineDriver} in the test fixtures) can ask about, instead of inferring it from thread states.
 *
 * <p>A thread's state says it is waiting; it cannot say that the thread has already been released. A thread that another thread
 * has just woken (a latch counted down, an event delivered to a probe it waits on) goes on reporting {@code WAITING} until the
 * scheduler runs it, however long that takes on a loaded machine, so a harness that read "everything is waiting" from states could
 * take a thread that is about to act for one that is blocked. A wait registered here is asked instead: it carries the condition that
 * releases it (the probe's own predicate, the latch having reached zero), and the harness evaluates it. A wait is blocked only if
 * its thread is waiting <em>and</em> its condition does not hold; the moment the condition holds the thread counts as running,
 * whether or not it has been scheduled yet. No elapsed time is involved.
 *
 * <p>Outside a run that a harness has opened (a contract run against a real backend, by a consumer) every method here does what
 * the plain construct does and records nothing. A thread belongs to the run whose thread group it was created in, which every thread
 * a contract starts inherits.
 */
public final class RunWaits implements AutoCloseable {

    private static final Map<ThreadGroup, RunWaits> RUNS = new ConcurrentHashMap<>();

    /** One registered wait: what releases it, and which wait it is (numbered in the order they were entered, so two are never the same). */
    private record Entry(BooleanSupplier released, long id) {}

    private final ThreadGroup group;
    private final Map<Thread, Entry> waiting = new ConcurrentHashMap<>();
    private final java.util.concurrent.atomic.AtomicLong registrations = new java.util.concurrent.atomic.AtomicLong();

    private RunWaits(ThreadGroup group) {
        this.group = group;
    }

    /** Opens the registry of the run made of the threads of {@code run}; closing it ends the run's tracking. */
    public static RunWaits open(ThreadGroup run) {
        RunWaits waits = new RunWaits(run);
        if (RUNS.putIfAbsent(run, waits) != null) {
            throw new IllegalStateException("the run of " + run.getName() + " is already open");
        }
        return waits;
    }

    @Override
    public void close() {
        RUNS.remove(group, this);
        waiting.clear();
    }

    /** What a registered wait runs: the blocking call itself. */
    @FunctionalInterface
    public interface Blocking<T, E extends Exception> {
        T run() throws E;
    }

    /**
     * Runs {@code body}, a blocking call, registered as a wait that is over when {@code released} holds. The condition must be safe to
     * evaluate from another thread and must not block (a volatile read, a count, a thread's liveness). The registration ends when the
     * body does, however it does.
     */
    public static <T, E extends Exception> T waiting(BooleanSupplier released, Blocking<T, E> body) throws E {
        RunWaits run = current();
        if (run == null) {
            return body.run();
        }
        Thread self = Thread.currentThread();
        Entry mine = new Entry(released, run.registrations.incrementAndGet());
        Entry outer = run.waiting.put(self, mine);
        try {
            return body.run();
        } finally {
            if (outer == null) {
                run.waiting.remove(self, mine);
            } else {
                run.waiting.put(self, outer);
            }
        }
    }

    /** {@link CountDownLatch#await(long, TimeUnit)}, registered: the thread is released when the latch reaches zero. */
    public static boolean await(CountDownLatch latch, long timeout, TimeUnit unit) throws InterruptedException {
        return waiting(() -> latch.getCount() == 0, () -> latch.await(timeout, unit));
    }

    /** {@link CountDownLatch#await()}, registered. */
    public static void await(CountDownLatch latch) throws InterruptedException {
        waiting(() -> latch.getCount() == 0, () -> {
            latch.await();
            return null;
        });
    }

    /**
     * Whether {@code thread}'s registered wait is over: empty if it is in no registered wait, otherwise true when its condition holds
     * (it has been released, whether or not it has run yet) and false when it is still blocked. A condition that cannot be evaluated
     * counts as holding, which is the safe answer: the thread is taken for running.
     */
    public Optional<Boolean> released(Thread thread) {
        Entry entry = waiting.get(thread);
        if (entry == null) {
            return Optional.empty();
        }
        try {
            return Optional.of(entry.released().getAsBoolean());
        } catch (RuntimeException e) {
            return Optional.of(true);
        }
    }

    /**
     * Which registered wait {@code thread} is in, if it is in one: a number that is never the same for two waits, so that a thread that was
     * released, ran, and entered another wait in between two looks is not mistaken for one that stayed blocked.
     */
    public java.util.OptionalLong registration(Thread thread) {
        Entry entry = waiting.get(thread);
        return entry == null ? java.util.OptionalLong.empty() : java.util.OptionalLong.of(entry.id());
    }

    /** Whether the calling thread is a thread of a run that a harness has opened (it was created in the run's thread group). */
    public static boolean inRun() {
        return current() != null;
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
