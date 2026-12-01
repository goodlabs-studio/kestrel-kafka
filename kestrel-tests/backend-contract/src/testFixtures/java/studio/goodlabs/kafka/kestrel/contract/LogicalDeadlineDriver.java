// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;


import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import studio.goodlabs.kafka.kestrel.determinism.ManualTimeSource;

/**
 * Concludes the waits of a test double that runs on a clock a test controls, at their own logical deadlines, when nothing but time
 * can conclude them.
 *
 * <p>An observation wait for an event a deliberately flawed double never records would otherwise end only after the same span of
 * real time. When every thread of the run (the explicitly registered participants of the run) is blocked and the double has no
 * recording on its way to a subscriber, nothing in the run can cause the event; the only thing left that can end the waits is the
 * clock. The driver then moves the clock to {@link ManualTimeSource#nextDeadline()}, exactly, never in arbitrary steps, so time
 * passes as it would if everything else were idle, in no coarser grain: the earliest wait or scheduled work comes due at its own
 * logical time, and a hold bound that falls before a probe's deadline comes due first.
 *
 * <p>An idle double is not a completed one (docs/development/test-determinism.md, section 3): a double that is only quiet while another
 * thread is about to record has a runnable thread, or a recording in flight, and the driver does not advance.
 *
 * <p>Normal contract waits publish a committed mechanical park in {@link RunWaits}, after establishing the deadline and before
 * blocking. An actor cannot perform caller work after commitment without withdrawing it. The release condition takes precedence
 * over the park: even a thread that has not yet been scheduled after wakeup is runnable once its release condition holds.
 * Actor/park transitions, timer changes and delivery activity notify the driver; a timed fallback covers uninstrumented JDK releases,
 * thread termination and opaque waits.
 * Opaque wait bodies (adversarial test seams) additionally require native WAITING/TIMED_WAITING, which never suffices by itself.
 * Anything not established as blocked can act and the clock does not move: the driver fails closed. The decision is re-validated
 * by the clock under its ownership of advancement, immediately before the move. The driver is a
 * test-infrastructure thread: it decides no verdict, and its own real-time bound is the watchdog of whoever runs it.
 */
public final class LogicalDeadlineDriver implements AutoCloseable {

    // Some standard JDK primitives and opaque adversarial seams have no release notification hook.
    private static final long FALLBACK_MILLIS = 5;

    private final ManualTimeSource time;
    private final BooleanSupplier doubleIsBusy;
    private final RunWaits waits;
    private final java.util.function.Predicate<Thread> deliveryThread;
    private final Thread thread;
    private final Thread invoker = Thread.currentThread();
    private final AtomicReference<Throwable> failure = new AtomicReference<>();
    private volatile boolean closed;
    private volatile int advances;
    private volatile int snapshotRejections;
    private long validatedGeneration; // driver thread only
    private final Runnable betweenLooks;
    private final long fallbackMillis;
    private final ManualTimeSource.ChangeSubscription clockChanges;

    public LogicalDeadlineDriver(ManualTimeSource time, RunWaits waits, BooleanSupplier doubleIsBusy) {
        this(time, waits, doubleIsBusy, t -> false, () -> {});
    }

    public LogicalDeadlineDriver(ManualTimeSource time, RunWaits waits, BooleanSupplier doubleIsBusy,
            java.util.function.Predicate<Thread> deliveryThread) {
        this(time, waits, doubleIsBusy, deliveryThread, () -> {});
    }

    LogicalDeadlineDriver(ManualTimeSource time, RunWaits waits, BooleanSupplier doubleIsBusy, Runnable betweenLooks) {
        this(time, waits, doubleIsBusy, t -> false, betweenLooks);
    }

    LogicalDeadlineDriver(ManualTimeSource time, RunWaits waits, BooleanSupplier doubleIsBusy,
            java.util.function.Predicate<Thread> deliveryThread, Runnable betweenLooks) {
        this(time, waits, doubleIsBusy, deliveryThread, betweenLooks, FALLBACK_MILLIS);
    }

    LogicalDeadlineDriver(ManualTimeSource time, RunWaits waits, BooleanSupplier doubleIsBusy,
            java.util.function.Predicate<Thread> deliveryThread, Runnable betweenLooks, long fallbackMillis) {
        if (fallbackMillis <= 0) throw new IllegalArgumentException("positive fallback required");
        this.fallbackMillis = fallbackMillis;
        this.time = time;
        this.waits = java.util.Objects.requireNonNull(waits);
        this.doubleIsBusy = doubleIsBusy;
        this.deliveryThread = deliveryThread;
        this.betweenLooks = betweenLooks;
        if (!waits.owns(invoker)) throw new IllegalStateException("the clock invoker must be registered before launch");
        this.thread = new Thread(this::drive, "logical-deadline-driver");
        this.thread.setDaemon(true);
        clockChanges = time.observeChanges(waits::readinessChanged, waits.executionReadiness());
        try {
            waits.start(this.thread);
        } catch (RuntimeException | Error e) {
            clockChanges.close();
            throw e;
        }
    }

    /** Identity of the scheduler, which is owned but does not participate in readiness checks or method cleanup. */
    Thread actor() { return thread; }

    private volatile int evaluations;
    // Diagnostic boundary for tests: the generation for which the driver has committed to waiting.
    private volatile long waitingForGeneration = -1;
    long waitingForGeneration() { return waitingForGeneration; }


    /** How many times the driver has looked at the run and decided whether to move the clock: a state of the driver, for tests. */
    public int evaluations() {
        return evaluations;
    }

    /** How many times snapshots differed or a readiness notification invalidated a decision. */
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
            long observed = waits.readinessGeneration();
            evaluations++;
            if (stallDiagnosis.isEmpty() && System.nanoTime() - started > 20_000_000_000L) {
                StringBuilder report = new StringBuilder("nextDeadline=" + time.nextDeadline() + " busy=" + doubleIsBusy.getAsBoolean());
                for (Thread actor : waits.actors()) {
                    if (actor == thread || actor.getState() == Thread.State.TERMINATED) continue;
                    report.append("\n  ").append(actor.getName()).append(' ').append(actor.getState());
                    for (StackTraceElement frame : actor.getStackTrace()) {
                        report.append("\n      at ").append(frame);
                        if (frame.getClassName().startsWith("studio.goodlabs")) {
                            break;
                        }
                    }
                }
                stallDiagnosis = report.toString();
            }
            try {
                if (time.nextDeadline().isPresent() && quiescent()) {
                    // The decision is taken again while this call owns advancement and before anything moves (the condition is evaluated
                    // by the clock under its ownership), and the deadline is read and the clock moved under the same ownership: nothing
                    // that was decided a moment ago, or read a moment ago, is acted on.
                    if (time.advanceToNextDeadlineIf(this::quiescent, move -> {
                        boolean committed = waits.commitIfGeneration(validatedGeneration, move);
                        if (!committed) snapshotRejections++;
                        return committed;
                    })) {
                        advances++;
                        continue;
                    }
                }
            } catch (IllegalStateException e) {
                if (e.getMessage() == null || !e.getMessage().startsWith("the clock is already being advanced")) {
                    failure.compareAndSet(null, e);
                    return;
                }
                // Another advance owns the clock right now: it is the run's own, not a stalled wait.
            } catch (Throwable t) {
                failure.compareAndSet(null, t);
                return;
            }
            try {
                waitingForGeneration = observed;
                if (!closed) waits.awaitReadinessChange(observed, fallbackMillis);
            } catch (InterruptedException e) {
                if (!closed) failure.compareAndSet(null, e);
                Thread.currentThread().interrupt();
                return;
            } finally {
                waitingForGeneration = -1;
            }
        }
    }

    /**
     * Whether nothing of the run can act without the clock: the double has no recording on its way, and every thread of the run is in
     * a wait that says it is blocked. It is a conjunction of facts, each asked of the thing that knows it, and it fails closed: what
     * cannot be shown to be blocked is taken to be able to act, and the clock does not move (a wait nothing concludes is then ended by
     * the probe's real-time watchdog, which is an infrastructure failure and never a detection).
     *
     * <ul>
     *   <li>A pending launch or an actor without a registered wait can act.
     *   <li>A committed mechanical park is blocked exactly when its release condition does not hold, independently of the JVM's
     *       native blocked-state report. A just-released actor can act even while it still reports WAITING.
     *   <li>For an opaque test wait body, native blocked state is additionally required; it cannot claim a committed park.
     *   <li>A join registered with {@link RunWaits#join} is blocked exactly while its target is alive and its watchdog has not expired.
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
        long generation = waits.readinessGeneration();
        Map<Thread, Long> first = look();
        if (first == null) {
            return false;
        }
        betweenLooks.run();
        Map<Thread, Long> second = look();
        if (!first.equals(second) || generation != waits.readinessGeneration()) {
            snapshotRejections++;
            return false;
        }
        validatedGeneration = generation;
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
        Map<Thread, Long> picture = new HashMap<>();
        boolean invokerBlocked = false;
        for (Thread actor : waits.actors()) {
            if (actor == thread || deliveryThread.test(actor) || waits.bodyExited(actor)) continue;
            // Distinguish terminal actors from registered pending launches. Neither requires blocked-state sampling.
            if (!actor.isAlive()) {
                if (actor.getState() == Thread.State.TERMINATED) continue;
                return null;
            }
            java.util.Optional<RunWaits.Look> looked = waits.look(actor);
            if (looked.isEmpty()) return null;
            RunWaits.Look wait = looked.get();
            if (wait.released() || !wait.consistent()) return null;
            // A committed mechanical park has an installed release condition and no further caller work before blocking.
            // Only opaque blocking bodies require a JVM-state check as additional (not sufficient) evidence of blocking.
            if (!wait.committedPark()) {
                Thread.State state = actor.getState();
                if (state != Thread.State.WAITING && state != Thread.State.TIMED_WAITING) return null;
            }
            picture.put(actor, wait.registration());
            if (actor == invoker) invokerBlocked = true;
        }
        // A new delivery may have been queued during the look.
        if (doubleIsBusy.getAsBoolean()) return null;
        return invokerBlocked ? picture : null;
    }

    @Override
    public void close() {
        closed = true;
        waits.readinessChanged();
        try {
            thread.join(10_000);
            if (thread.isAlive()) {
                failure.compareAndSet(null, new IllegalStateException("logical deadline driver did not terminate"));
                thread.interrupt();
            }
        } catch (InterruptedException e) {
            failure.compareAndSet(null, e);
            thread.interrupt();
            Thread.currentThread().interrupt();
        } finally {
            clockChanges.close();
        }
    }
}
