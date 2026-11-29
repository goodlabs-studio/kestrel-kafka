// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.determinism;

import java.time.Duration;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Drives a call that blocks on a {@link ManualTimeSource} for a bound, so that an absence ("nothing satisfied the wait, and it
 * ended when its bound passed") is asserted on the wait itself and not on a sleep.
 *
 * <p>Nothing here asserts that a thread got somewhere by waiting a while: the call is known to be blocked because the time
 * source holds a wait that ends at exactly the bound. The only real-time bound is a watchdog that fails the test instead of
 * hanging it.
 */
public final class VirtualWaits {

    private static final Duration WATCHDOG = Duration.ofSeconds(30);

    private static final ExecutorService THREADS = Executors.newCachedThreadPool(runnable -> {
        Thread thread = new Thread(runnable, "virtual-wait");
        thread.setDaemon(true);
        return thread;
    });

    private VirtualWaits() {}

    /**
     * Calls {@code blocking} on its own thread and returns what it returns once the call has ended <em>exactly</em> at
     * {@code bound} of virtual time: it is waiting for that deadline, is still waiting one nanosecond before it, and returns when
     * the last nanosecond passes. A call that ends before the bound (whatever it returns) fails the test: it did not wait for
     * what it was asked to wait for, and that is the defect this exists to catch.
     */
    public static <T> T endingExactlyAt(ManualTimeSource time, Duration bound, Callable<T> blocking) throws Exception {
        return endingExactlyAt(time, bound, () -> {}, blocking);
    }

    /** A step of a test that may throw. */
    @FunctionalInterface
    public interface Ready {
        void reached() throws Exception;
    }

    /**
     * As {@link #endingExactlyAt(ManualTimeSource, Duration, Callable)}, running {@code ready} once the call is known to be
     * waiting and before any time passes: the place to wait, by notification, for whatever the bound must not outrun (the
     * delivery of events the wait is meant to have seen, for example).
     */
    public static <T> T endingExactlyAt(ManualTimeSource time, Duration bound, Ready ready, Callable<T> blocking) throws Exception {
        long deadline = time.nanoTime() + bound.toNanos();
        CompletableFuture<T> call = new CompletableFuture<>();
        THREADS.execute(() -> {
            try {
                call.complete(blocking.call());
            } catch (Throwable t) {
                call.completeExceptionally(t);
            }
        });
        waitingUntil(time, deadline, call, "before any time passed");
        ready.reached();
        if (bound.compareTo(Duration.ZERO) > 0) {
            time.advance(bound.minusNanos(1));
            waitingUntil(time, deadline, call, "one nanosecond before its bound");
            time.advance(Duration.ofNanos(1));
        }
        return result(call);
    }

    /**
     * Returns once the call is blocked in a wait that ends at exactly {@code deadline} of virtual time, and fails the test at
     * once, on its own message, if the call ends instead: the call that should be waiting did not wait.
     */
    public static void blockedUntil(ManualTimeSource time, long deadline, java.util.concurrent.Future<?> call, String what)
            throws Exception {
        CompletableFuture<Object> watched = new CompletableFuture<>();
        THREADS.execute(() -> {
            try {
                watched.complete(call.get());
            } catch (Throwable t) {
                watched.completeExceptionally(t);
            }
        });
        waitingUntil(time, deadline, watched, what);
    }

    /** Blocks until a wait that ends at {@code deadline} is held by the time source, failing if {@code call} ends first. */
    private static <T> void waitingUntil(ManualTimeSource time, long deadline, CompletableFuture<T> call, String when)
            throws Exception {
        CompletableFuture<Void> blocked = new CompletableFuture<>();
        THREADS.execute(() -> {
            try {
                time.awaitWaiterWithDeadline(deadline);
                blocked.complete(null);
            } catch (Throwable t) {
                blocked.completeExceptionally(t);
            }
        });
        try {
            CompletableFuture.anyOf(call, blocked).get(WATCHDOG.toNanos(), TimeUnit.NANOSECONDS);
        } catch (ExecutionException e) {
            if (!call.isCompletedExceptionally()) {
                throw e;
            }
        } catch (TimeoutException e) {
            throw new AssertionError("neither the call ended nor a wait for its bound was held, " + when, e);
        }
        if (call.isDone()) {
            String ended = call.isCompletedExceptionally() ? "threw" : "returned " + call.join();
            throw new AssertionError("the call ended " + when + " instead of waiting for its bound: it " + ended);
        }
    }

    private static <T> T result(java.util.concurrent.Future<T> call) throws Exception {
        try {
            return call.get(WATCHDOG.toNanos(), TimeUnit.NANOSECONDS);
        } catch (TimeoutException e) {
            throw new AssertionError("the call had not ended " + WATCHDOG + " of real time after it was released" + System.lineSeparator() + threadDump(), e);
        } catch (ExecutionException e) {
            if (e.getCause() instanceof Exception cause) {
                throw cause;
            }
            throw e;
        }
    }

    /** The stacks of the threads a hung virtual-time test is most likely to be stuck in, for the failure message. */
    private static String threadDump() {
        StringBuilder out = new StringBuilder();
        Thread.getAllStackTraces().forEach((thread, stack) -> {
            if (thread.getName().startsWith("kestrel") || thread.getName().startsWith("virtual-wait")
                    || thread.getName().startsWith("ForkJoinPool") || thread.getName().startsWith("scripted")) {
                out.append(thread.getName()).append(" ").append(thread.getState()).append(System.lineSeparator());
                for (StackTraceElement frame : stack) {
                    out.append("    at ").append(frame).append(System.lineSeparator());
                }
            }
        });
        return out.toString();
    }

    /** Starts {@code blocking} on its own thread, for a test that releases it by an event and not by time. */
    public static <T> CompletableFuture<T> start(Callable<T> blocking) {
        CompletableFuture<T> call = new CompletableFuture<>();
        THREADS.execute(() -> {
            try {
                call.complete(blocking.call());
            } catch (Throwable t) {
                call.completeExceptionally(t);
            }
        });
        return call;
    }

    /** The result of a started call, bounded by the watchdog only. */
    public static <T> T get(java.util.concurrent.Future<T> call) throws Exception {
        return result(call);
    }

    /**
     * Stops the test's own threads and requires that nothing of the test is left on {@code time}: no scheduled work and no thread in
     * a wait. The threads are interrupted and awaited (a real-time watchdog fails the test rather than hanging it), because a thread
     * that is leaving its wait is not yet out of the count.
     */
    public static void assertQuiescent(ExecutorService threads, ManualTimeSource time) {
        threads.shutdownNow();
        try {
            if (!threads.awaitTermination(WATCHDOG.toNanos(), java.util.concurrent.TimeUnit.NANOSECONDS)) {
                throw new AssertionError("the test's threads did not end within " + WATCHDOG + " of real time");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
        time.assertNoOutstandingWork();
    }
}
