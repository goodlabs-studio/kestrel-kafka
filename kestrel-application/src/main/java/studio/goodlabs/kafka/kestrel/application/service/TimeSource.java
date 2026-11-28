package studio.goodlabs.kafka.kestrel.application.service;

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

    /** Waits on {@code condition}, whose {@code lock} the caller holds, for at most {@code nanos}. */
    void awaitNanos(Lock lock, Condition condition, long nanos) throws InterruptedException;

    /** Waits on {@code monitor}, which the caller has locked with {@code synchronized}, for at most {@code nanos}. */
    void timedWait(Object monitor, long nanos) throws InterruptedException;

    /** Waits for {@code thread} to end, for at most {@code nanos}; the caller re-tests {@link Thread#isAlive()}. */
    default void timedJoin(Thread thread, long nanos) throws InterruptedException {
        long limit = nanoTime() + nanos;
        synchronized (thread) {
            while (thread.isAlive()) {
                long left = limit - nanoTime();
                if (left <= 0) {
                    return;
                }
                timedWait(thread, left);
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
        public void awaitNanos(Lock lock, Condition condition, long nanos) throws InterruptedException {
            condition.awaitNanos(nanos);
        }

        @Override
        public void timedWait(Object monitor, long nanos) throws InterruptedException {
            TimeUnit.NANOSECONDS.timedWait(monitor, nanos);
        }

        @Override
        public void timedJoin(Thread thread, long nanos) throws InterruptedException {
            TimeUnit.NANOSECONDS.timedJoin(thread, nanos);
        }
    }
}
