// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.service;

import java.util.List;
import java.util.function.BooleanSupplier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.Lock;

/**
 * The monotonic time and the timed waits an execution owner (a runner, a registry, a session lifecycle) uses for a
 * behavioural deadline. It is internal: no scenario, capability or wire contract mentions it, and the default is the
 * system's own clock.
 *
 * <p>The waits take the lock or monitor the caller holds so that an implementation that controls time can wake the
 * waiter when its deadline is reached. Like {@link Condition#awaitNanos}, a wait may return early or for no reason:
 * callers recompute what is left from {@link #nanoTime()} and re-test their own condition.
 *
 * <p>A watchdog that must fire even when logical time cannot advance (a child process that does not exit, a socket)
 * does not use this: it stays on the system clock.
 */
public interface TimeSource {

    /** A monotonic reading; only differences between two readings of one source mean anything. */
    long nanoTime();

    /**
     * Waits on {@code condition}, whose {@code lock} the caller holds, until {@code deadlineNanos} on this source's clock. The
     * deadline is absolute: the caller fixes it once, and the implementation decides atomically with respect to the passage of
     * time whether it has already been reached. A relative duration computed by the caller would let a controlled clock move
     * between the computation and the wait, and so extend a deadline that had already been established.
     */
    default void awaitUntil(Lock lock, Condition condition, long deadlineNanos) throws InterruptedException {
        awaitUntil(lock, condition, deadlineNanos, WaitBoundary.NONE);
    }

    void awaitUntil(Lock lock, Condition condition, long deadlineNanos, WaitBoundary boundary) throws InterruptedException;

    /** Optional, run-owned coordination of engine actors and published mechanical waits. Internal only. */
    interface ExecutionReadiness {
        ExecutionReadiness NONE = new ExecutionReadiness() {};
        default void register(List<Thread> batch) {}
        default void exited(Thread actor) {}
        default void startFailed(Thread actor) {}
        default void actorFailed(Throwable failure) {}
        /** Only scheduler-visible, nonblocking state changes; never call the clock or foreign code here. */
        default void transition(Runnable publish) { publish.run(); }
        default WaitBoundary boundary(BooleanSupplier released) { return WaitBoundary.NONE; }
    }

    default ExecutionReadiness executionReadiness() { return ExecutionReadiness.NONE; }


    /** Internal notification of the actual monitor park boundary, not of entry to an arbitrary blocking operation. */
    interface WaitBoundary {
        WaitBoundary NONE = new WaitBoundary() {
            @Override public void parked() {}
            @Override public void resumed() {}
        };

        /** Deadline established; no caller work may occur before the matching resumed notification. */
        void parked();

        /** The mechanical wait has returned, including interruption or spurious wakeup. */
        void resumed();
    }

    /** Waits on {@code monitor}, which the caller has locked with {@code synchronized}, until {@code deadlineNanos}. */
    default void waitUntil(Object monitor, long deadlineNanos) throws InterruptedException {
        waitUntil(monitor, deadlineNanos, WaitBoundary.NONE);
    }

    /**
     * As above, but expose the actual park boundary to an execution coordinator. A logical implementation must install its
     * deadline before publishing parked, and withdraw that publication before returning to caller code. An already reached
     * deadline needs no park. Callbacks must not block or execute scenario work.
     */
    void waitUntil(Object monitor, long deadlineNanos, WaitBoundary boundary) throws InterruptedException;

    /** Waits for {@code thread} to end, at most until {@code deadlineNanos}; the caller re-tests {@link Thread#isAlive()}. */
    default void joinUntil(Thread thread, long deadlineNanos) throws InterruptedException {
        synchronized (thread) {
            while (thread.isAlive()) {
                if (deadlineNanos - nanoTime() <= 0) {
                    return;
                }
                waitUntil(thread, deadlineNanos);
            }
        }
    }

    /** The system's monotonic clock and its own waits. */
    static TimeSource system() {
        return SystemTimeSource.INSTANCE;
    }

    /** The default: delegates to the JDK. */
    final class SystemTimeSource implements TimeSource {
        static final SystemTimeSource INSTANCE = new SystemTimeSource();

        private SystemTimeSource() {}

        @Override
        public long nanoTime() {
            return System.nanoTime();
        }

        @Override
        public void awaitUntil(Lock lock, Condition condition, long deadlineNanos, WaitBoundary boundary) throws InterruptedException {
            if (deadlineNanos - System.nanoTime() <= 0) return;
            boundary.parked();
            try {
                condition.awaitNanos(Math.max(0, deadlineNanos - System.nanoTime()));
            } finally {
                boundary.resumed();
            }
        }

        @Override
        public void waitUntil(Object monitor, long deadlineNanos, WaitBoundary boundary) throws InterruptedException {
            long left = deadlineNanos - System.nanoTime();
            if (left > 0) {
                boundary.parked();
                try {
                    long remaining = deadlineNanos - System.nanoTime();
                    if (remaining > 0) TimeUnit.NANOSECONDS.timedWait(monitor, remaining);
                } finally {
                    boundary.resumed();
                }
            }
        }

        @Override
        public void joinUntil(Thread thread, long deadlineNanos) throws InterruptedException {
            long left = deadlineNanos - System.nanoTime();
            if (left > 0) {
                TimeUnit.NANOSECONDS.timedJoin(thread, left);
            }
        }
    }
}
