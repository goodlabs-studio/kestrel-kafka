// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;


import java.util.HashMap;
import java.util.Map;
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
 * thread is about to record has a runnable thread, or a recording in flight, and the driver does not advance.
 *
 * <p>Whether a thread is blocked is asked of the thread, never inferred from how long its state has stayed the same. A thread that
 * has just been woken still reports {@code WAITING} until the scheduler runs it, so a state says "waiting", never "not released". A
 * wait registered in {@link RunWaits} (a probe's wait, a latch of a contract or of the double) carries the condition that releases it,
 * and the thread counts as blocked only if it waits <em>and</em> that condition does not hold; the invoker joined to a live thread of
 * the run is blocked while that thread lives. Anything else is taken to be able to act and the clock does not move: the driver fails
 * closed. The decision is re-validated by the clock under its ownership of advancement, immediately before the move. The driver is a
 * test-infrastructure thread: it decides no verdict, and its own real-time bound is the watchdog of whoever runs it.
 */
public final class LogicalDeadlineDriver implements AutoCloseable {

    private static final long POLL_NANOS = 100_000;

    private final ManualTimeSource time;
    private final ThreadGroup run;
    private final BooleanSupplier doubleIsBusy;
    private final RunWaits waits;
    private final java.util.function.Predicate<Thread> deliveryThread;
    private final Thread thread;
    private final Thread invoker = Thread.currentThread();
    private final AtomicReference<Throwable> failure = new AtomicReference<>();
    private volatile boolean closed;
    private volatile int advances;
    private volatile int snapshotRejections;
    private final Runnable betweenLooks;

    /**
     * @param time the controlled clock the double (and its probes) run on
     * @param run the group of threads that make up the run: the driver advances only while all of them are blocked
     * @param doubleIsBusy true while the double has work on its way that no thread state shows (a recording handed to a delivery thread)
     */
    public LogicalDeadlineDriver(ManualTimeSource time, ThreadGroup run, BooleanSupplier doubleIsBusy) {
        this(time, run, doubleIsBusy, null);
    }

    /**
     * @param waits the registered waits of the run (see {@link RunWaits}), or null when the run registers none: no thread is then
     *     blocked but an invoker joined to a live thread of the run, and the clock does not otherwise move
     */
    public LogicalDeadlineDriver(ManualTimeSource time, ThreadGroup run, BooleanSupplier doubleIsBusy, RunWaits waits) {
        this(time, run, doubleIsBusy, waits, t -> false);
    }

    /**
     * @param deliveryThread which threads are the double's own delivery threads, by identity (a thread's name is not ownership): their
     *     activity is accounted for by {@code doubleIsBusy}, so they are not looked at
     */
    public LogicalDeadlineDriver(
            ManualTimeSource time, ThreadGroup run, BooleanSupplier doubleIsBusy, RunWaits waits, java.util.function.Predicate<Thread> deliveryThread) {
        this(time, run, doubleIsBusy, waits, deliveryThread, () -> {});
    }

    /**
     * @param betweenLooks what runs between the first look at the run and the second, on the driver's thread: a seam for a test to make
     *     what a loaded machine could make happen there (a thread released and entering another wait) happen on purpose
     */
    LogicalDeadlineDriver(
            ManualTimeSource time, ThreadGroup run, BooleanSupplier doubleIsBusy, RunWaits waits, Runnable betweenLooks) {
        this(time, run, doubleIsBusy, waits, t -> false, betweenLooks);
    }

    LogicalDeadlineDriver(
            ManualTimeSource time, ThreadGroup run, BooleanSupplier doubleIsBusy, RunWaits waits,
            java.util.function.Predicate<Thread> deliveryThread, Runnable betweenLooks) {
        this.time = time;
        this.run = run;
        this.doubleIsBusy = doubleIsBusy;
        this.waits = waits;
        this.deliveryThread = deliveryThread;
        this.betweenLooks = betweenLooks;
        this.thread = new Thread(this::drive, "logical-deadline-driver");
        this.thread.setDaemon(true);
        this.thread.start();
    }

    private volatile int evaluations;

    /** How many times the driver has looked at the run and decided whether to move the clock: a state of the driver, for tests. */
    public int evaluations() {
        return evaluations;
    }

    /** How many times the two looks at the run differed, so that the run was not taken for quiescent: a state of the driver, for tests. */
    public int snapshotRejections() {
        return snapshotRejections;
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
        if (count == threads.length) {
            return null; // enumeration may be truncated; never advance on an incomplete picture
        }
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
            if (time.nextDeadline().isPresent() && quiescent()) {
                try {
                    // The decision is taken again while this call owns advancement and before anything moves (the condition is evaluated
                    // by the clock under its ownership), and the deadline is read and the clock moved under the same ownership: nothing
                    // that was decided a moment ago, or read a moment ago, is acted on.
                    if (time.advanceToNextDeadlineIf(this::quiescent)) {
                        advances++;
                        continue;
                    }
                } catch (IllegalStateException e) {
                    if (e.getMessage() == null || !e.getMessage().startsWith("the clock is already being advanced")) {
                        failure.compareAndSet(null, e);
                    }
                    // another advance owns the clock right now: it is the run's own, not a stalled wait
                }
            }
            LockSupport.parkNanos(POLL_NANOS);
            Thread.yield();
        }
    }

    private static final java.lang.management.ThreadMXBean THREADS = java.lang.management.ManagementFactory.getThreadMXBean();

    /**
     * Whether nothing of the run can act without the clock: the double has no recording on its way, and every thread of the run is in
     * a wait that says it is blocked. It is a conjunction of facts, each asked of the thing that knows it, and it fails closed: what
     * cannot be shown to be blocked is taken to be able to act, and the clock does not move (a wait nothing concludes is then ended by
     * the probe's real-time watchdog, which is an infrastructure failure and never a detection).
     *
     * <ul>
     *   <li>A thread that is running, contending for a monitor, or not yet started can act.
     *   <li>A thread in a registered wait ({@link RunWaits}) is blocked exactly when its release condition does not hold. It is asked,
     *       not sampled: a thread that was just released reports {@code WAITING} until it is scheduled, and its condition already holds.
     *   <li>The invoker in {@code Thread.join} of a thread of the run is blocked exactly while that thread is alive.
     *   <li>A thread in any other wait (a queue, a lock, a latch or future the harness does not own) cannot be shown to be blocked, so it
     *       can act. There is no inference from how long its state has stayed the same.
     * </ul>
     *
     * <p>The invoker must itself be blocked in one of those ways: a run whose invoker is running, or in a wait that is not registered,
     * is not quiescent.
     *
     * <p>Supported execution model, which is what makes the two looks enough: everything that can release a thread of the run is a
     * thread of the run (the double's delivery thread, accounted for by its in-flight count, included), or the clock, or the probe's real-time
     * watchdog (which releases through a registered condition and ends the wait in an infrastructure failure). A stimulus from a thread
     * outside the run, which no look can see, is refused where it enters the double (see {@code ObservingBackend}).
     */
    private boolean quiescent() {
        Map<Thread, Long> first = look();
        if (first == null) {
            return false;
        }
        betweenLooks.run();
        Map<Thread, Long> second = look();
        if (!first.equals(second)) {
            snapshotRejections++;
            return false;
        }
        return true;
    }

    /**
     * One look at the run: null when anything of it can act, otherwise which wait each blocked thread is in. The threads are looked at one
     * after another, so a single look is not a consistent picture: a thread B that is looked at later can have released a thread A that was
     * looked at earlier (a latch counted down, an event delivered) and then have blocked itself before it is looked at. {@link #quiescent}
     * therefore looks twice, and the two must be the same: every release by a thread of the run happens before that thread is seen blocked,
     * so before the second look, where the released thread's condition holds, or, if it ran and entered another wait meanwhile, where it
     * is in a different wait (waits are numbered, so a new one is never taken for the one the thread was in before).
     */
    private Map<Thread, Long> look() {
        if (doubleIsBusy.getAsBoolean()) {
            return null;
        }
        Thread[] threads = new Thread[run.activeCount() + 8];
        int count = run.enumerate(threads, true);
        if (count == threads.length) {
            return null; // enumeration may be truncated; never advance on an incomplete picture
        }
        Map<Thread, Long> picture = new HashMap<>();
        boolean invokerBlocked = false;
        for (int i = 0; i < count; i++) {
            Thread t = threads[i];
            if (t == Thread.currentThread() || deliveryThread.test(t)) {
                continue;
            }
            java.lang.management.ThreadInfo info = THREADS.getThreadInfo(t.getId(), 0);
            if (info == null || info.getThreadState() == Thread.State.TERMINATED) {
                continue;
            }
            Thread.State state = info.getThreadState();
            if (state != Thread.State.WAITING && state != Thread.State.TIMED_WAITING) {
                return null;
            }
            java.util.Optional<RunWaits.Look> looked = waits == null ? java.util.Optional.empty() : waits.look(t);
            if (looked.isPresent()) {
                RunWaits.Look wait = looked.get();
                if (wait.released() || !wait.consistent()) {
                    // released (about to run, whenever it is scheduled), or no longer in the wait the condition was asked about
                    return null;
                }
                picture.put(t, wait.registration());
            } else if (t == invoker && isJoinOfALiveThreadOfTheRun(threads, count, info)) {
                // blocked exactly while the thread joined is alive; which join it is is the number of waits it has entered
                picture.put(t, -1 - info.getWaitedCount());
            } else {
                return null;
            }
            if (t == invoker) {
                invokerBlocked = true;
            }
        }
        return invokerBlocked ? picture : null;
    }

    /** Whether the thread {@code info} describes waits in a join of a thread of the run that is still alive. */
    private static boolean isJoinOfALiveThreadOfTheRun(Thread[] threads, int count, java.lang.management.ThreadInfo info) {
        if (info.getLockInfo() == null || !info.getLockInfo().getClassName().equals("java.lang.Thread")) {
            return false;
        }
        int identity = info.getLockInfo().getIdentityHashCode();
        for (int i = 0; i < count; i++) {
            if (System.identityHashCode(threads[i]) == identity) {
                return threads[i].isAlive();
            }
        }
        return false;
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
