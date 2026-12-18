// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

/**
 * The only clock and scheduler a binding session uses (feature scenario.binding-session.v1): the host's own timers (the attach and reattach
 * bounds, the heartbeat, the bound of an invocation and the cleanup bound) are armed here, and a test replaces it with one it advances by hand so
 * that the order in which a timer and a message reach the session is chosen, never raced (docs/development/test-determinism.md). Firing a task must
 * only hand an event to the run's session lane; it never does the session's work itself.
 */
public interface BindingTimers {
    /** A monotonic time, in milliseconds, on this scheduler's own clock. */
    long nowMillis();

    /** Runs {@code task} once, after {@code delayMillis} of this scheduler's time. */
    Cancellable schedule(long delayMillis, Runnable task);

    /** A scheduled task that has not fired may be cancelled; cancelling one that has fired or been cancelled does nothing. */
    interface Cancellable {
        void cancel();
    }

    /** The real clock and one daemon scheduler thread shared by every session of the process. */
    static BindingTimers system() {
        return RealTimers.INSTANCE;
    }

    /** The real implementation, kept apart so the interface stays a contract. */
    final class RealTimers implements BindingTimers {
        private static final RealTimers INSTANCE = new RealTimers();
        private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(task -> {
            Thread thread = new Thread(task, "kestrel-binding-timers");
            thread.setDaemon(true);
            return thread;
        });

        private RealTimers() {}

        @Override
        public long nowMillis() {
            return TimeUnit.NANOSECONDS.toMillis(System.nanoTime());
        }

        @Override
        public Cancellable schedule(long delayMillis, Runnable task) {
            ScheduledFuture<?> scheduled = scheduler.schedule(task, Math.max(0, delayMillis), TimeUnit.MILLISECONDS);
            return () -> scheduled.cancel(false);
        }
    }
}
