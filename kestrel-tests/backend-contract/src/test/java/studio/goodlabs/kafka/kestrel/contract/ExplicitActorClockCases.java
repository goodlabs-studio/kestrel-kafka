// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.OptionalLong;
import java.util.concurrent.Flow;
import studio.goodlabs.kafka.kestrel.application.port.in.StepProgress;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.FaultInjectionPort;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterMutationPort;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterObservationPort;
import studio.goodlabs.kafka.kestrel.application.port.out.StateInspectionPort;
import studio.goodlabs.kafka.kestrel.application.port.out.WorkloadDriver;
import studio.goodlabs.kafka.kestrel.application.service.StepScenarioRunner;
import studio.goodlabs.kafka.kestrel.domain.assertion.AssertionResult;
import studio.goodlabs.kafka.kestrel.domain.assertion.ProtocolAssertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import studio.goodlabs.kafka.kestrel.domain.capability.BackendCapabilities;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.cluster.BootstrapEndpoints;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSessionId;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateRequest;
import studio.goodlabs.kafka.kestrel.domain.state.StateSnapshot;
import studio.goodlabs.kafka.kestrel.domain.state.StateValue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import studio.goodlabs.kafka.kestrel.determinism.ManualTimeSource;
import studio.goodlabs.kafka.kestrel.application.service.TimeSource;

/** Executable acceptance cases shared by the standalone verifier and native JUnit suite. */
public final class ExplicitActorClockCases {
    private static final Duration BOUND = Duration.ofSeconds(10);
    private static final long WATCHDOG_MILLIS = 30_000;

    private ExplicitActorClockCases() {}

    @FunctionalInterface
    private interface Body { void run() throws Exception; }

    private static void require(boolean condition, String detail) {
        if (!condition) throw new AssertionError(detail);
    }

    private static void until(BooleanSupplier condition, String detail) {
        long start = System.nanoTime();
        while (!condition.getAsBoolean()) {
            require(System.nanoTime() - start < TimeUnit.MILLISECONDS.toNanos(WATCHDOG_MILLIS), detail);
            Thread.yield();
        }
    }

    private static final class Run implements AutoCloseable {
        final ThreadGroup group = new ThreadGroup("explicit-clock-test");
        final RunWaits waits = RunWaits.open(group);
        final ManualTimeSource time = new ManualTimeSource();
        final long origin = time.nanoTime();
        final AtomicReference<Throwable> thrown = new AtomicReference<>();
        Thread root;

        void start(Body body) {
            root = new Thread(group, () -> {
                try { body.run(); }
                catch (Throwable t) { thrown.set(t); }
            }, "explicit-clock-root");
            root.setDaemon(true);
            waits.start(root);
        }

        void finish() throws Exception {
            root.join(WATCHDOG_MILLIS);
            require(!root.isAlive(), "root failed its termination watchdog");
            if (thrown.get() != null) throw new AssertionError("root failed", thrown.get());
        }

        @Override public void close() {
            // Interrupt remaining actors only after the test's positive termination assertions.
            waits.interruptActors();
            try {
                for (Thread actor : waits.actors()) {
                    if (actor.isAlive()) actor.join(WATCHDOG_MILLIS);
                    require(!actor.isAlive(), "surviving test actor: " + actor.getName());
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError("interrupted while cleaning up test actors", e);
            } finally {
                waits.close();
            }
            time.assertNoOutstandingWork();
        }
    }

    /** A registered but not yet started actor is runnable work, even though JVM enumeration cannot discover it. */
    public static void pendingLaunchHoldsClock() throws Exception {
        try (Run run = new Run()) {
            AtomicReference<Thread> pending = new AtomicReference<>();
            AtomicReference<LogicalDeadlineDriver> driver = new AtomicReference<>();
            CountDownLatch gate = new CountDownLatch(1);
            run.start(() -> {
                Thread child = new Thread(() -> {}, "pending-actor");
                child.setDaemon(true);
                run.waits.register(child);
                pending.set(child);
                try (LogicalDeadlineDriver d = new LogicalDeadlineDriver(run.time, run.waits, () -> false)) {
                    driver.set(d);
                    run.time.schedule(BOUND, "release root", gate::countDown);
                    RunWaits.await(gate, WATCHDOG_MILLIS, TimeUnit.MILLISECONDS);
                    require(run.time.nanoTime() - run.origin == BOUND.toNanos(), "deadline not exact");
                    require(d.failure() == null, "clock driver failed");
                }
            });
            until(() -> pending.get() != null && driver.get() != null && run.time.nextDeadline().isPresent() || !run.root.isAlive(),
                    "root did not schedule the deadline");
            until(() -> (run.root.getState() == Thread.State.TIMED_WAITING && run.waits.look(run.root).isPresent())
                    || !run.root.isAlive(), "root did not register its blocked wait");
            require(run.root.isAlive(), "clock advanced before launch");
            int seen = driver.get().evaluations();
            until(() -> driver.get().evaluations() >= seen + 20 || !run.root.isAlive(), "driver stopped evaluating");
            require(run.time.nanoTime() == run.origin, "clock advanced before launch");
            pending.get().start(); // explicitly registered before launch; this is the controlled launch seam
            run.finish();
            require(driver.get().advances() == 1, "expected one exact advance after launch");
        }
    }

    /** Joining a known child is an explicit wait, not an inference from the VM's lock identity. */
    public static void joinsParticipateInReadiness() throws Exception {
        try (Run run = new Run()) {
            run.start(() -> {
                try (LogicalDeadlineDriver d = new LogicalDeadlineDriver(run.time, run.waits, () -> false)) {
                    CountDownLatch gate = new CountDownLatch(1);
                    AtomicBoolean finished = new AtomicBoolean();
                    run.time.schedule(BOUND, "release child", gate::countDown);
                    Thread child = RunWaits.fork("child-awaiting-time", () -> {
                        try { RunWaits.await(gate); finished.set(true); }
                        catch (InterruptedException e) { Thread.currentThread().interrupt(); }
                    });
                    RunWaits.join(child, WATCHDOG_MILLIS);
                    require(finished.get() && !child.isAlive(), "join did not establish child completion");
                    require(run.time.nanoTime() - run.origin == BOUND.toNanos(), "join was not released at logical deadline");
                    require(d.failure() == null, "clock driver failed");
                }
            });
            run.finish();
        }
    }

    /** Future completion participates in readiness, including when the future's owner depends on logical time. */
    public static void futuresParticipateInReadiness() throws Exception {
        try (Run run = new Run()) {
            run.start(() -> {
                try (LogicalDeadlineDriver d = new LogicalDeadlineDriver(run.time, run.waits, () -> false)) {
                    CountDownLatch gate = new CountDownLatch(1);
                    run.time.schedule(BOUND, "release future owner", gate::countDown);
                    FutureTask<Integer> future = new FutureTask<>(() -> { RunWaits.await(gate); return 42; });
                    Thread actor = RunWaits.fork("future-owner", future);
                    require(RunWaits.get(future, WATCHDOG_MILLIS, TimeUnit.MILLISECONDS) == 42, "wrong future result");
                    RunWaits.join(actor, WATCHDOG_MILLIS);
                    require(run.time.nanoTime() - run.origin == BOUND.toNanos(), "future did not complete at exact deadline");
                    require(d.failure() == null, "clock driver failed");
                }
            });
            run.finish();
        }
    }

    /** Group membership without registration does not confer authority, even if an exception is swallowed. */
    public static void unregisteredActorRejected() throws Exception {
        try (Run run = new Run()) {
            AtomicReference<Throwable> rejected = new AtomicReference<>();
            run.start(() -> {
                Thread foreign = new Thread(() -> {
                    try { RunWaits.await(new CountDownLatch(0)); }
                    catch (Throwable t) { rejected.set(t); }
                }, "same-group-but-not-owned");
                foreign.setDaemon(true);
                foreign.start(); // deliberately bypass registration in this negative case
                foreign.join(WATCHDOG_MILLIS);
                require(!foreign.isAlive(), "unauthorized actor did not finish");
                require(!run.waits.owns(foreign), "group membership conferred ownership");
                require(rejected.get() instanceof IllegalStateException, "unregistered wait was accepted");
                require(run.waits.infrastructureFailure() == rejected.get(), "swallowed ownership violation was lost");
            });
            run.finish();
        }
    }

    /** A caught watchdog cannot turn into a behavioural pass or a detector assertion. */
    public static void caughtWatchdogRemainsInfrastructureFailure() throws Exception {
        try (Run run = new Run()) {
            run.start(() -> {
                FutureTask<Integer> never = new FutureTask<>(() -> 42);
                try {
                    RunWaits.get(never, 1, TimeUnit.MILLISECONDS);
                    throw new AssertionError("uncompleted future returned");
                } catch (ObservationProbe.WatchdogExpired expected) {
                    require(run.waits.infrastructureFailure() == expected, "watchdog was not retained");
                    require(run.time.nanoTime() == run.origin, "watchdog changed logical time");
                }
            });
            run.finish();
        }
    }

    /** A nested wait that returns cannot restore the old readiness epoch (an ABA snapshot). */
    public static void nestedWaitChangesReadinessEpoch() throws Exception {
        try (Run run = new Run()) {
            run.start(() -> RunWaits.waiting(() -> false, () -> {
                Thread self = Thread.currentThread();
                long first = run.waits.look(self).orElseThrow().registration();
                RunWaits.await(new CountDownLatch(0));
                long restored = run.waits.look(self).orElseThrow().registration();
                require(restored != first, "nested wait restored a stale readiness epoch");
                return null;
            }));
            run.finish();
        }
    }

    /** The scheduler owns its scheduled callbacks; they are not unauthorized stimuli. */
    public static void scheduledCallbackHasOwnership() throws Exception {
        try (Run run = new Run()) {
            AtomicBoolean owned = new AtomicBoolean();
            run.start(() -> {
                try (LogicalDeadlineDriver d = new LogicalDeadlineDriver(run.time, run.waits, () -> false)) {
                    CountDownLatch gate = new CountDownLatch(1);
                    run.time.schedule(BOUND, "owned clock callback", () -> {
                        owned.set(run.waits.owns(Thread.currentThread()));
                        gate.countDown();
                    });
                    RunWaits.await(gate, WATCHDOG_MILLIS, TimeUnit.MILLISECONDS);
                    require(owned.get(), "clock callback was not an owned actor");
                    require(d.failure() == null, "clock driver failed");
                }
            });
            run.finish();
        }
    }

    /** An owned actor's uncaught error is infrastructure failure even if its parent joins successfully. */
    public static void uncaughtActorFailureRetained() throws Exception {
        try (Run run = new Run()) {
            run.start(() -> {
                IllegalStateException failure = new IllegalStateException("uncaught actor failure");
                Thread child = new Thread(() -> { throw failure; }, "uncaught-actor");
                child.setDaemon(true);
                child.setUncaughtExceptionHandler((actor, thrown) -> {}); // suppress expected test output only
                RunWaits.startActor(child);
                RunWaits.join(child, WATCHDOG_MILLIS);
                require(run.waits.infrastructureFailure() == failure, "uncaught actor error was lost");
            });
            run.finish();
        }
    }

    /** Joining a registered but unlaunched actor cannot manufacture completion. */
    public static void pendingJoinIsRejected() throws Exception {
        try (Run run = new Run()) {
            run.start(() -> {
                Thread child = new Thread(() -> {}, "unlaunched-join-target");
                run.waits.register(child);
                try {
                    RunWaits.join(child, WATCHDOG_MILLIS);
                    throw new AssertionError("joining an unlaunched actor falsely completed");
                } catch (IllegalStateException expected) {
                    require(run.waits.infrastructureFailure() == expected, "invalid join was not retained");
                }
            });
            run.finish();
        }
    }

    /** A survivor of a closed scope cannot escape into the unmanaged actor path. */
    public static void sealedScopeRefusesSurvivorLaunch() throws Exception {
        try (Run run = new Run()) {
            CountDownLatch reached = new CountDownLatch(1);
            CountDownLatch proceed = new CountDownLatch(1);
            AtomicBoolean launched = new AtomicBoolean();
            run.start(() -> {
                reached.countDown();
                // The controller establishes closure before allowing this deliberately surviving actor to act.
                proceed.await();
                try {
                    RunWaits.fork("must-not-launch", () -> launched.set(true));
                    throw new AssertionError("surviving actor escaped the sealed scope");
                } catch (IllegalStateException expected) {
                    require(run.waits.infrastructureFailure() == expected, "escaped launch refusal not retained");
                }
            });
            require(reached.await(WATCHDOG_MILLIS, TimeUnit.MILLISECONDS), "root did not reach closure gate");
            run.waits.close();
            proceed.countDown();
            run.finish();
            require(!launched.get(), "sealed actor launched work");
        }
    }

    /** A committed monitor park is visible before native blocking; its logical deadline is already registered. */
    public static void committedParkBeforeNativeBlock() throws Exception {
        try (Run run = new Run()) {
            run.start(() -> {
                Object monitor = new Object();
                long deadline = run.origin + BOUND.toNanos();
                AtomicBoolean firstTimerRan = new AtomicBoolean();
                try (LogicalDeadlineDriver d = new LogicalDeadlineDriver(run.time, run.waits, () -> false)) {
                    run.time.schedule(BOUND.dividedBy(2), "pre-park decision", () -> firstTimerRan.set(true));
                    TimeSource.WaitBoundary delegate = RunWaits.parkBoundary(() -> run.time.nanoTime() >= deadline);
                    synchronized (monitor) {
                        run.time.waitUntil(monitor, deadline, new TimeSource.WaitBoundary() {
                            @Override public void parked() {
                                require(run.time.outstanding().contains("a thread waiting on this time source"),
                                        "park published before deadline registration");
                                delegate.parked();
                                // Test-only seam: delay the mechanical wait after commitment without performing any stimulus.
                                // A driver requiring native WAITING cannot run the earlier timer while this actor is runnable.
                                int seen = d.evaluations();
                                until(() -> firstTimerRan.get() || d.evaluations() >= seen + 100,
                                        "driver did not evaluate the committed park");
                                require(firstTimerRan.get(), "committed park still depends on native thread state");
                            }
                            @Override public void resumed() { delegate.resumed(); }
                        });
                    }
                    require(run.time.nanoTime() == deadline, "monitor wait ended at wrong logical time");
                    require(run.waits.look(Thread.currentThread()).isEmpty(), "park was not withdrawn on return");
                    require(d.failure() == null, "clock driver failed");
                }
            });
            run.finish();
        }
    }

    /** A real observation probe publishes its precise park after setting up the deadline, not around caller work. */
    public static void observationParkIsCommitted() throws Exception {
        try (Run run = new Run()) {
            AtomicBoolean busy = new AtomicBoolean(true);
            run.start(() -> {
                try (LogicalDeadlineDriver d = new LogicalDeadlineDriver(run.time, run.waits, busy::get)) {
                    ObservationProbe probe = ObservationProbe.unattached(Long.MAX_VALUE, run.time);
                    require(!probe.awaitEvents(1, BOUND), "missing observation was reported present");
                    require(run.time.nanoTime() == run.origin + BOUND.toNanos(), "observation deadline not exact");
                    require(run.waits.look(Thread.currentThread()).isEmpty(), "observation park leaked");
                    require(d.failure() == null, "clock driver failed");
                }
            });
            run.time.awaitWaiterWithDeadline(run.origin + BOUND.toNanos());
            until(() -> run.waits.look(run.root).map(RunWaits.Look::committedPark).orElse(false) || !run.root.isAlive(),
                    "observation did not publish a committed park");
            require(run.root.isAlive(), "observation terminated without a clock advance");
            require(run.time.nanoTime() == run.origin, "busy double permitted advancement");
            busy.set(false);
            run.finish();
        }
    }

    /** An already satisfied deadline is not a registered wait. */
    public static void elapsedDeadlineDoesNotPark() throws Exception {
        try (Run run = new Run()) {
            run.start(() -> {
                Object monitor = new Object();
                AtomicInteger notifications = new AtomicInteger();
                synchronized (monitor) {
                    run.time.waitUntil(monitor, run.origin, new TimeSource.WaitBoundary() {
                        @Override public void parked() { notifications.incrementAndGet(); }
                        @Override public void resumed() { notifications.incrementAndGet(); }
                    });
                }
                require(notifications.get() == 0, "elapsed deadline manufactured a park");
                require(run.time.outstanding().isEmpty(), "elapsed deadline left work scheduled");
            });
            run.finish();
        }
    }

    /** Interruption withdraws the park and removes the clock's timer even though time has not advanced. */
    public static void interruptionWithdrawsPark() throws Exception {
        try (Run run = new Run()) {
            run.start(() -> {
                Object monitor = new Object();
                synchronized (monitor) {
                    try {
                        run.time.waitUntil(monitor, run.origin + BOUND.toNanos(), RunWaits.parkBoundary(() -> false));
                        throw new AssertionError("interrupted wait returned normally");
                    } catch (InterruptedException expected) {
                        require(run.waits.look(Thread.currentThread()).isEmpty(), "interruption leaked committed park");
                        require(run.time.outstanding().isEmpty(), "interruption leaked timer");
                        require(run.time.nanoTime() == run.origin, "interruption moved time");
                    }
                }
            });
            until(() -> run.waits.look(run.root).map(RunWaits.Look::committedPark).orElse(false), "wait was not committed");
            run.root.interrupt();
            run.finish();
        }
    }

    /** Foreign blocking code cannot claim the trusted mechanical park contract. */
    public static void foreignPrimitivesRefusedBeforeExecution() throws Exception {
        try (Run run = new Run()) {
            run.start(() -> {
                AtomicBoolean invoked = new AtomicBoolean();
                FutureTask<Integer> foreign = new FutureTask<>(() -> 1) {
                    @Override public Integer get(long timeout, TimeUnit unit) {
                        invoked.set(true);
                        return 1;
                    }
                };
                try {
                    RunWaits.get(foreign, WATCHDOG_MILLIS, TimeUnit.MILLISECONDS);
                    throw new AssertionError("foreign future was accepted");
                } catch (IllegalStateException expected) {
                    require(run.waits.infrastructureFailure() == expected, "foreign future refusal was lost");
                }
                CountDownLatch latch = new CountDownLatch(0) {
                    @Override public void await() { invoked.set(true); }
                };
                try {
                    RunWaits.await(latch);
                    throw new AssertionError("foreign latch was accepted");
                } catch (IllegalStateException expected) {
                    require(expected.getMessage().contains("unsupported latch"), "wrong refusal");
                }
                require(!invoked.get(), "foreign blocking code executed");
            });
            run.finish();
        }
    }

    /** The other future implementation used by shared contracts participates in committed readiness. */
    public static void completableFuturePark() throws Exception {
        try (Run run = new Run()) {
            run.start(() -> {
                try (LogicalDeadlineDriver d = new LogicalDeadlineDriver(run.time, run.waits, () -> false)) {
                    CompletableFuture<Integer> future = new CompletableFuture<>();
                    run.time.schedule(BOUND, "complete future", () -> future.complete(42));
                    require(RunWaits.get(future, WATCHDOG_MILLIS, TimeUnit.MILLISECONDS) == 42, "wrong future result");
                    require(run.time.nanoTime() == run.origin + BOUND.toNanos(), "future deadline not exact");
                    require(d.failure() == null, "clock driver failed");
                }
            });
            run.finish();
        }
    }

    /** A released committed park is runnable even if its mechanical wait has not returned. */
    public static void releasedCommittedParkHoldsClock() throws Exception {
        try (Run run = new Run()) {
            Object monitor = new Object();
            AtomicReference<LogicalDeadlineDriver> driver = new AtomicReference<>();
            AtomicBoolean wake = new AtomicBoolean();
            CountDownLatch parked = new CountDownLatch(1);
            run.start(() -> {
                try (LogicalDeadlineDriver d = new LogicalDeadlineDriver(run.time, run.waits, () -> false)) {
                    driver.set(d);
                    // Synthetic seam: hold the released-before-rescheduling window open. No caller work is performed here.
                    TimeSource.WaitBoundary delegate = RunWaits.parkBoundary(() -> true);
                    synchronized (monitor) {
                        while (!wake.get()) {
                            run.time.waitUntil(monitor, run.origin + BOUND.toNanos(), new TimeSource.WaitBoundary() {
                                @Override public void parked() { delegate.parked(); parked.countDown(); }
                                @Override public void resumed() { delegate.resumed(); }
                            });
                            require(run.time.nanoTime() == run.origin, "released committed park permitted clock advancement");
                        }
                    }
                    require(d.failure() == null, "clock driver failed");
                }
            });
            require(parked.await(WATCHDOG_MILLIS, TimeUnit.MILLISECONDS), "released park was not registered");
            int seen = driver.get().evaluations();
            until(() -> driver.get().evaluations() >= seen + 100 || !run.root.isAlive(), "driver did not evaluate released park");
            try {
                require(run.time.nanoTime() == run.origin, "released committed park permitted clock advancement");
            } finally {
                synchronized (monitor) { wake.set(true); monitor.notifyAll(); }
            }
            run.finish();
            require(driver.get().advances() == 0, "released park advanced time");
        }
    }

    /** Early notifications withdraw the old park; reusing a boundary publishes a fresh epoch. */
    public static void earlyWakeCreatesNewParkEpoch() throws Exception {
        try (Run run = new Run()) {
            Object monitor = new Object();
            AtomicInteger released = new AtomicInteger();
            CountDownLatch[] parked = {new CountDownLatch(1), new CountDownLatch(1)};
            long[] epochs = new long[2];
            run.start(() -> {
                TimeSource.WaitBoundary delegate = RunWaits.parkBoundary(() -> false);
                for (int i = 0; i < 2; i++) {
                    int round = i;
                    synchronized (monitor) {
                        while (released.get() <= round) {
                            run.time.waitUntil(monitor, run.origin + BOUND.toNanos(), new TimeSource.WaitBoundary() {
                                @Override public void parked() {
                                    delegate.parked();
                                    epochs[round] = run.waits.look(Thread.currentThread()).orElseThrow().registration();
                                    parked[round].countDown();
                                }
                                @Override public void resumed() { delegate.resumed(); }
                            });
                            require(run.waits.look(Thread.currentThread()).isEmpty(), "early wake left stale park");
                        }
                    }
                }
                require(epochs[1] > epochs[0], "reused park did not establish a new epoch");
                require(run.time.nanoTime() == run.origin, "early notifications advanced time");
            });
            for (int i = 0; i < 2; i++) {
                require(parked[i].await(WATCHDOG_MILLIS, TimeUnit.MILLISECONDS), "park not established in round " + i);
                synchronized (monitor) { released.incrementAndGet(); monitor.notifyAll(); }
            }
            run.finish();
        }
    }

    /** A signal between a decision and its park must not be lost; no native thread-state inference is involved. */
    public static void notificationBeforeParkIsRetained() throws Exception {
        try (Run run = new Run()) {
            long observed = run.waits.readinessGeneration();
            run.waits.readinessChanged();
            require(run.waits.awaitReadinessChange(observed, 1), "notification before park was lost");
            require(!run.waits.awaitReadinessChange(run.waits.readinessGeneration(), 1), "invented readiness change");
        }
    }

    /** Timer changes must notify even when no actor enters or leaves a wait; detach on scope exit. */
    public static void clockNotificationLifecycle() throws Exception {
        try (Run run = new Run()) {
            AtomicInteger signals = new AtomicInteger();
            Runnable listener = signals::incrementAndGet;
            ManualTimeSource.ChangeSubscription first = run.time.observeChanges(listener);
            try (ManualTimeSource.ChangeSubscription subscription = first) {
                require(subscription != null, "missing subscription");
                try {
                    run.time.observeChanges(listener);
                    throw new AssertionError("duplicate listener registration was accepted");
                } catch (IllegalStateException expected) {
                    require(expected.getMessage().contains("already has"), "wrong duplicate-listener error");
                }
                var timer = run.time.schedule(BOUND, "cancelled", () -> {});
                require(signals.get() == 1, "timer registration did not notify");
                require(timer.cancel(), "timer was not cancelled");
                require(signals.get() == 2, "timer cancellation did not notify");
                run.time.advance(Duration.ZERO);
                require(signals.get() == 3, "manual advancement release did not notify");
            }
            var timer = run.time.schedule(BOUND, "after detach", () -> {});
            timer.cancel();
            require(signals.get() == 3, "detached listener still notified");
            try (ManualTimeSource.ChangeSubscription second = run.time.observeChanges(listener)) {
                require(second != null, "missing replacement subscription");
                first.close(); // Closing an old subscription cannot detach a new one, even for the same callback.
                var later = run.time.schedule(BOUND, "replacement listener", () -> {});
                later.cancel();
                require(signals.get() == 5, "old subscription detached its replacement");
            }
        }
    }

    /** The driver wakes from an idle park when the owner installs the first timer, without waiting for its fallback. */
    public static void timerNotificationWakesDriver() throws Exception {
        try (Run run = new Run()) {
            AtomicReference<LogicalDeadlineDriver> driver = new AtomicReference<>();
            CountDownLatch gate = new CountDownLatch(1);
            run.start(() -> {
                try (LogicalDeadlineDriver d = new LogicalDeadlineDriver(run.time, run.waits, () -> false,
                        t -> false, () -> {}, 60_000)) {
                    driver.set(d);
                    RunWaits.await(gate, WATCHDOG_MILLIS, TimeUnit.MILLISECONDS);
                    require(run.time.nanoTime() == run.origin + BOUND.toNanos(), "timer did not run at its logical deadline");
                }
            });
            until(() -> driver.get() != null && run.waits.look(run.root).isPresent()
                    && driver.get().waitingForGeneration() == run.waits.readinessGeneration(), "driver did not commit to an idle park");
            run.time.schedule(BOUND, "new deadline while idle", gate::countDown);
            run.finish();
            require(driver.get().failure() == null && driver.get().advances() == 1, "timer notification did not drive one advance");
        }
    }

    /** A registered park triggers a new decision even if the prior decision found a runnable invoker. */
    public static void parkNotificationWakesDriver() throws Exception {
        try (Run run = new Run()) {
            AtomicReference<LogicalDeadlineDriver> driver = new AtomicReference<>();
            CountDownLatch allowPark = new CountDownLatch(1);
            CountDownLatch gate = new CountDownLatch(1);
            CountDownLatch ready = new CountDownLatch(1);
            run.start(() -> {
                try (LogicalDeadlineDriver d = new LogicalDeadlineDriver(run.time, run.waits, () -> false,
                        t -> false, () -> {}, 60_000)) {
                    driver.set(d);
                    run.time.schedule(BOUND, "release root", gate::countDown);
                    ready.countDown();
                    // Deliberate test seam: the unregistered wait cannot authorize time advancement.
                    require(allowPark.await(WATCHDOG_MILLIS, TimeUnit.MILLISECONDS), "test did not allow park");
                    RunWaits.await(gate, WATCHDOG_MILLIS, TimeUnit.MILLISECONDS);
                }
            });
            require(ready.await(WATCHDOG_MILLIS, TimeUnit.MILLISECONDS), "deadline was not installed");
            until(() -> driver.get().waitingForGeneration() == run.waits.readinessGeneration(), "driver did not commit to waiting");
            require(run.time.nanoTime() == run.origin, "clock advanced before committed park");
            allowPark.countDown();
            run.finish();
            require(driver.get().failure() == null && driver.get().advances() == 1, "park notification did not drive one advance");
        }
    }

    /** Even equal wait snapshots cannot authorize advancement across an observed readiness generation change. */
    public static void generationChangeInvalidatesSnapshot() throws Exception {
        try (Run run = new Run()) {
            AtomicReference<LogicalDeadlineDriver> driver = new AtomicReference<>();
            AtomicBoolean changed = new AtomicBoolean();
            CountDownLatch gate = new CountDownLatch(1);
            run.start(() -> {
                try (LogicalDeadlineDriver d = new LogicalDeadlineDriver(run.time, run.waits, () -> false, t -> false, () -> {
                    if (changed.compareAndSet(false, true)) run.waits.readinessChanged();
                }, 60_000)) {
                    driver.set(d);
                    run.time.schedule(BOUND, "release root", gate::countDown);
                    RunWaits.await(gate, WATCHDOG_MILLIS, TimeUnit.MILLISECONDS);
                }
            });
            run.finish();
            require(changed.get() && driver.get().snapshotRejections() >= 1, "changed readiness generation authorized a snapshot");
            require(driver.get().advances() == 1 && driver.get().failure() == null, "did not recover from rejected snapshot");
        }
    }

    /** The readiness owner must refuse a stale generation at the actual clock commit. */
    public static void staleCommitRejected() throws Exception {
        try (Run run = new Run()) {
            run.time.schedule(BOUND, "pending", () -> {});
            long observed = run.waits.readinessGeneration();
            boolean moved = run.time.advanceToNextDeadlineIf(() -> {
                run.waits.readinessChanged();
                return true;
            }, move -> run.waits.commitIfGeneration(observed, move));
            require(!moved && run.time.nanoTime() == run.origin, "stale generation committed clock move");
            long fresh = run.waits.readinessGeneration();
            require(run.time.advanceToNextDeadlineIf(() -> true, move -> run.waits.commitIfGeneration(fresh, move)), "fresh commit refused");
            require(run.time.nanoTime() - run.origin == BOUND.toNanos(), "wrong deadline");
        }
    }

    /** A controlled gate notifies before an unrelated fallback could authorize another advance. */
    public static void controlledGateAndTask() throws Exception {
        try (Run run = new Run()) {
            run.start(() -> {
                RunWaits.Gate gate = new RunWaits.Gate(1);
                RunWaits.Task<Integer> task = new RunWaits.Task<>(() -> { RunWaits.await(gate); return 42; });
                try (LogicalDeadlineDriver driver = new LogicalDeadlineDriver(run.time, run.waits, () -> false,
                        t -> false, () -> {}, 60_000)) {
                    run.time.schedule(BOUND, "open owned gate", gate::countDown);
                    Thread worker = RunWaits.fork("owned-task", task);
                    require(RunWaits.get(task, WATCHDOG_MILLIS, TimeUnit.MILLISECONDS) == 42, "task result");
                    RunWaits.join(worker, WATCHDOG_MILLIS);
                    require(run.time.nanoTime() - run.origin == BOUND.toNanos(), "wrong controlled gate deadline");
                    require(driver.failure() == null, "driver failed");
                }
            });
            run.finish();
        }
    }

    /** Run the actual engine with registered workload/parallel actors, explicit parks, and no timely polling fallback. */
    public static void controlledScenarioLifecycle() throws Exception {
        try (Run run = new Run()) {
            run.start(() -> {
                var arrival = new RunWaits.Gate(1);
                var read = new RunWaits.Gate(1);
                var restore = new RunWaits.Gate(1);
                var restored = new AtomicBoolean();
                var rule = new studio.goodlabs.kafka.kestrel.domain.fault.RuleId("prepared");
                var resumed = new AtomicBoolean();
                var query = new StateQuery.PartitionOffsets(Set.of(new TopicPartition("t", 0)));
                var subscriber = new AtomicReference<Flow.Subscriber<? super ScenarioEvent>>();
                var session = new ClusterSession() {
                    @Override public ClusterSessionId id() { return new ClusterSessionId("controlled-scenario"); }
                    @Override public BootstrapEndpoints bootstrapEndpoints() { return new BootstrapEndpoints(List.of("unused:1")); }
                    @Override public BackendCapabilities runtimeCapabilities() {
                        return BackendCapabilities.of(CoreCapabilities.OBSERVATION, CoreCapabilities.STATE_INSPECTION, query.capability(),
                                CoreCapabilities.FAULT_ARMING);
                    }
                    @Override public FaultInjectionPort faults() {
                        return new FaultInjectionPort() {
                            @Override public studio.goodlabs.kafka.kestrel.application.port.out.ArmedRule arm(
                                    studio.goodlabs.kafka.kestrel.domain.fault.FaultRule armed) {
                                require(armed.id().equals(rule), "wrong preparation");
                                subscriber.get().onNext(new ScenarioEvent.RuleArmed(
                                        new studio.goodlabs.kafka.kestrel.domain.event.EventId("armed"), 1, java.time.Instant.EPOCH,
                                        rule, java.util.Optional.empty()));
                                return new studio.goodlabs.kafka.kestrel.application.port.out.ArmedRule(rule, OptionalLong.of(1));
                            }
                            @Override public void disarm(studio.goodlabs.kafka.kestrel.domain.fault.RuleId id) {
                                require(id.equals(rule), "wrong restoration");
                                try { RunWaits.await(restore); }
                                catch (InterruptedException e) { throw new AssertionError(e); }
                                restored.set(true);
                            }
                        };
                    }
                    @Override public ClusterMutationPort mutations() { throw new AssertionError("unexpected mutation"); }
                    @Override public ClusterObservationPort observations() {
                        return position -> sink -> {
                            subscriber.set(sink);
                            run.time.schedule(Duration.ofSeconds(1), "establish subscription", () -> sink.onSubscribe(new Flow.Subscription() {
                                @Override public void request(long count) {}
                                @Override public void cancel() {}
                            }));
                        };
                    }
                    @Override public StateInspectionPort state() {
                        return request -> {
                            try { RunWaits.await(read); }
                            catch (InterruptedException e) { throw new AssertionError(e); }
                            return StateSnapshot.unordered(query, new StateValue.PartitionOffsetsValue(Map.of(
                                    new TopicPartition("t", 0), new StateValue.PartitionOffset(0, 5, OptionalLong.empty()))), "controlled probe");
                        };
                    }
                    @Override public void close() {
                        require(restored.get(), "session closed before restoration");
                        subscriber.get().onComplete();
                    }
                };
                WorkloadDriver.Cooperative workload = (endpoints, checkpoints) -> {
                    RunWaits.await(arrival);
                    checkpoints.checkpoint("q");
                    resumed.set(true);
                    return new WorkloadObservations() {};
                };
                var assertion = new ProtocolAssertion() {
                    @Override public String name() { return "trace"; }
                    @Override public AssertionResult evaluate(List<ScenarioEvent> events) { return AssertionResult.pass(name()); }
                };
                var barrier = new Step.Barrier("b");
                var witness = new Step.Witness("w", StateRequest.unordered(query), Step.WitnessTiming.WHEN_REACHED);
                var scenario = new Scenario("controlled-scenario", new ClusterSpecification(1, List.of(new TopicSpec("t", 1)), KafkaTarget.of(3, 7)),
                        Set.of(), List.of(new Step.PrepareObservation(rule, studio.goodlabs.kafka.kestrel.domain.fault.RequestSelector.of(
                                studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds.PRODUCE, "t", 0,
                                new studio.goodlabs.kafka.kestrel.domain.fault.Occurrence(1,
                                        studio.goodlabs.kafka.kestrel.domain.fault.OccurrenceScope.TOPIC_PARTITION))),
                                new Step.StartWorkload(), new Step.AwaitWorkloadCheckpoint("q"),
                                new Step.Parallel("p", List.of(new Step.Branch("a", List.of(barrier)),
                                        new Step.Branch("b", List.of(witness, barrier))), Step.JoinPolicy.WAIT_ALL),
                                new Step.ResumeWorkload("q"), new Step.AwaitWorkload()), List.of(assertion), BOUND);
                try (LogicalDeadlineDriver driver = new LogicalDeadlineDriver(run.time, run.waits, () -> false,
                        t -> false, () -> {}, 60_000)) {
                    run.time.schedule(Duration.ofSeconds(2), "allow checkpoint arrival", arrival::countDown);
                    run.time.schedule(Duration.ofSeconds(3), "allow witness read", read::countDown);
                    run.time.schedule(Duration.ofSeconds(4), "allow restoration", restore::countDown);
                    var progress = StepProgress.create();
                    var outcome = StepScenarioRunner.withWorkload(workload).withTimeSource(run.time).run(scenario, session, progress);
                    require(outcome instanceof ScenarioOutcome.Passed, "controlled scenario failed: " + outcome + "\n" + driver.stallDiagnosis());
                    require(resumed.get(), "checkpoint resumed without workload completion");
                    require(restored.get(), "restoration never completed");
                    require(run.time.nanoTime() - run.origin == Duration.ofSeconds(4).toNanos(), "clock overshot controlled restoration");
                    require(driver.advances() == 4 && driver.failure() == null, "unexpected advancement: " + driver.advances());
                    require(run.waits.infrastructureFailure() == null, "actor ownership failed: " + run.waits.infrastructureFailure());
                    require(run.waits.actors().stream().filter(actor -> actor.getName().startsWith("kestrel-")).allMatch(actor -> !actor.isAlive()),
                            "engine actor survived the run");
                    require(progress.evidence().orElseThrow().witnesses().size() == 1, "missing witness evidence");
                }
            });
            run.finish();
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length == 1 && args[0].equals("engine")) { controlledScenarioLifecycle(); System.out.println("PASS controlled engine lifecycle"); return; }
        pendingLaunchHoldsClock();
        joinsParticipateInReadiness();
        futuresParticipateInReadiness();
        unregisteredActorRejected();
        caughtWatchdogRemainsInfrastructureFailure();
        nestedWaitChangesReadinessEpoch();
        scheduledCallbackHasOwnership();
        uncaughtActorFailureRetained();
        pendingJoinIsRejected();
        sealedScopeRefusesSurvivorLaunch();
        committedParkBeforeNativeBlock();
        observationParkIsCommitted();
        elapsedDeadlineDoesNotPark();
        interruptionWithdrawsPark();
        foreignPrimitivesRefusedBeforeExecution();
        completableFuturePark();
        releasedCommittedParkHoldsClock();
        earlyWakeCreatesNewParkEpoch();
        notificationBeforeParkIsRetained();
        clockNotificationLifecycle();
        timerNotificationWakesDriver();
        parkNotificationWakesDriver();
        generationChangeInvalidatesSnapshot();
        staleCommitRejected();
        controlledGateAndTask();
        controlledScenarioLifecycle();
        System.out.println("ExplicitActorClockCases: 26/26 passed");
    }
}
