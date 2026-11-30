// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import java.time.Duration;
import java.util.OptionalLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;
import studio.goodlabs.kafka.kestrel.determinism.ManualTimeSource;

/**
 * Concludes the waits of a test double that runs on a clock a test controls, at their own logical deadlines, when nothing but time
 * can conclude them.
 *
 * <p>An observation wait for an event a deliberately flawed double never records would otherwise end only after the same span of
 * real time. When every thread of the run (the group of threads the run's own thread created) is blocked and the double has no
 * recording on its way to a subscriber, nothing in the run can cause the event; the only thing left that can end the waits is the
 * clock. The driver then moves the clock to {@link ManualTimeSource#nextDeadline()}, exactly, never in arbitrary steps, so time
 * passes as it would if everything else were idle, in no coarser grain: the earliest wait or scheduled work comes due at its own
 * logical time, and a hold bound that falls before a probe's deadline comes due first.
 *
 * <p>An idle double is not a completed one (docs/development/test-determinism.md, section 3): a double that is only quiet while another
 * thread is about to record has a runnable thread, or a recording in flight, and the driver does not advance. The states are
 * sampled twice with a yield between, because a thread that has just been released can still report the state it was released
 * from. The driver is a test-infrastructure thread: it decides no verdict, and its own real-time bound is the watchdog of whoever
 * runs it.
 */
public final class LogicalDeadlineDriver implements AutoCloseable {

    private static final long POLL_NANOS = 100_000;

    private final ManualTimeSource time;
    private final ThreadGroup run;
    private final BooleanSupplier doubleIsBusy;
    private final Thread thread;
    private final Thread invoker = Thread.currentThread();
    private final AtomicReference<Throwable> failure = new AtomicReference<>();
    private volatile boolean closed;
    private volatile int advances;

    /**
     * @param time the controlled clock the double (and its probes) run on
     * @param run the group of threads that make up the run: the driver advances only while all of them are blocked
     * @param doubleIsBusy true while the double has work on its way that no thread state shows (a recording handed to a delivery thread)
     */
    public LogicalDeadlineDriver(ManualTimeSource time, ThreadGroup run, BooleanSupplier doubleIsBusy) {
        this.time = time;
        this.run = run;
        this.doubleIsBusy = doubleIsBusy;
        this.thread = new Thread(this::drive, "logical-deadline-driver");
        this.thread.setDaemon(true);
        this.thread.start();
    }

    private volatile int evaluations;

    /** How many times the driver has looked at the run and decided whether to move the clock: a state of the driver, for tests. */
    public int evaluations() {
        return evaluations;
    }

    /** How many times the clock was moved to a deadline. */
    public int advances() {
        return advances;
    }

    /** A failure of the clock's own advancement (a scheduled task failed, the work ran away), if one happened. */
    public Throwable failure() {
        return failure.get();
    }

    private volatile String stallDiagnosis = "";

    /** What the run's threads were doing when it had not ended 20 s of real time after the driver started: for a stalled run's report. */
    public String stallDiagnosis() {
        return stallDiagnosis;
    }

    private void drive() {
        long started = System.nanoTime();
        while (!closed) {
            evaluations++;
            if (stallDiagnosis.isEmpty() && System.nanoTime() - started > 20_000_000_000L) {
                StringBuilder report = new StringBuilder("nextDeadline=" + time.nextDeadline() + " busy=" + doubleIsBusy.getAsBoolean());
                Thread[] threads = new Thread[run.activeCount() + 8];
                int count = run.enumerate(threads, true);
                for (int i = 0; i < count; i++) {
                    report.append("\n  ").append(threads[i].getName()).append(' ').append(threads[i].getState());
                    for (StackTraceElement frame : threads[i].getStackTrace()) {
                        report.append("\n      at ").append(frame);
                        if (frame.getClassName().startsWith("studio.goodlabs")) {
                            break;
                        }
                    }
                }
                stallDiagnosis = report.toString();
            }
            long fingerprint = time.nextDeadline().isPresent() ? blockedFingerprint() : -1;
            long now = System.nanoTime();
            if (fingerprint != lastFingerprint) {
                lastFingerprint = fingerprint;
                unchangedSince = now;
            }
            // With no thread but the one that waits, nothing can have been released that the states do not show. With others, a
            // thread that was just released can still report the state it was released from, so the picture must also have
            // stayed the same (every thread waiting, none of them having entered another wait) for STABLE_NANOS of real time.
            boolean settled = fingerprint == 0 || (fingerprint > 0 && now - unchangedSince >= STABLE_NANOS);
            if (settled) {
                OptionalLong next = time.nextDeadline();
                if (next.isPresent()) {
                    long by = Math.max(0, next.getAsLong() - time.nanoTime());
                    try {
                        time.advanceAsDriver(Duration.ofNanos(by));
                        advances++;
                        lastFingerprint = -1;
                        continue;
                    } catch (IllegalStateException e) {
                        if (e.getMessage() == null || !e.getMessage().startsWith("the clock is already being advanced")) {
                            failure.compareAndSet(null, e);
                        }
                        // another advance owns the clock right now: it is the run's own, not a stalled wait
                    }
                }
            }
            LockSupport.parkNanos(POLL_NANOS);
            Thread.yield();
        }
    }

    private long lastFingerprint = -1;
    private long unchangedSince;
    private static final long STABLE_NANOS = 3_000_000;
    private static final java.lang.management.ThreadMXBean THREADS = java.lang.management.ManagementFactory.getThreadMXBean();

    /**
     * -1 when something of the run can still act (a thread is running or contending for a monitor, or the double has a recording on
     * its way); 0 when the only thread of the run is the one that waits; otherwise a number that identifies what the other
     * threads are waiting in, which changes whenever one of them enters another wait.
     *
     * <p>The waiting thread counts as waiting only in {@code Object.wait} (a probe's monitor, the double's lock) or {@code Thread.join}: a thread parked on
     * a lock, a condition or a latch (inside {@link ManualTimeSource#advance}, on the clock's own lock, which this driver also
     * takes) can be about to run on its own, so it is never taken for blocked. The states are read in one snapshot per thread.
     */
    private long blockedFingerprint() {
        if (doubleIsBusy.getAsBoolean()) {
            return -1;
        }
        Thread[] threads = new Thread[run.activeCount() + 8];
        int count = run.enumerate(threads, true);
        long fingerprint = 1;
        int others = 0;
        boolean invokerWaits = false;
        for (int i = 0; i < count; i++) {
            Thread t = threads[i];
            if (t == Thread.currentThread() || t.getName().equals("observing-double-delivery")) {
                continue;
            }
            java.lang.management.ThreadInfo info = THREADS.getThreadInfo(t.getId(), 0);
            if (info == null || info.getThreadState() == Thread.State.TERMINATED) {
                continue;
            }
            Thread.State state = info.getThreadState();
            if (state != Thread.State.WAITING && state != Thread.State.TIMED_WAITING) {
                return -1;
            }
            if (t == invoker) {
                // Object.wait (a probe's monitor, the double's lock) or Thread.join (a thread of the run it waits to end).
                if (info.getLockInfo() == null
                        || !(info.getLockInfo().getClassName().equals("java.lang.Object")
                                || info.getLockInfo().getClassName().equals("java.lang.Thread"))) {
                    return -1;
                }
                invokerWaits = true;
                continue;
            }
            others++;
            fingerprint = fingerprint * 31 + info.getWaitedCount() * 7 + info.getBlockedCount() + t.getId();
        }
        if (!invokerWaits) {
            return -1;
        }
        return others == 0 ? 0 : Math.abs(fingerprint) + 1;
    }

    @Override
    public void close() {
        closed = true;
        LockSupport.unpark(thread);
        try {
            thread.join(10_000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
