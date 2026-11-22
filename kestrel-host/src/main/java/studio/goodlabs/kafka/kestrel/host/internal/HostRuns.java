package studio.goodlabs.kafka.kestrel.host.internal;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import studio.goodlabs.kafka.kestrel.application.port.in.ExecuteScenario;
import studio.goodlabs.kafka.kestrel.application.port.in.StepProgress;
import studio.goodlabs.kafka.kestrel.application.port.out.ExternalSignals;
import studio.goodlabs.kafka.kestrel.domain.outcome.StepResult;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.WorkloadDriver;
import studio.goodlabs.kafka.kestrel.bootstrap.BackendRegistry;
import studio.goodlabs.kafka.kestrel.bootstrap.KestrelBootstrap;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.host.RunLimits;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;

/**
 * The runs of a host (D9, Proposed): a run is a resource of its own, owned by the principal, executed by the step engine on
 * a bounded executor, and retained in memory for the host's life (never evicted, never durable).
 *
 * <p>Admission of a creation (the key lookup, the caps and the reservation) is one step under {@link #lock}, which never
 * covers a backend call; the run itself executes on its own thread. A run's own state is guarded by the run's monitor and
 * changes forward only: {@code CREATED}, {@code RUNNING}, {@code TERMINAL}, once, with an immutable outcome.
 */
final class HostRuns {

    private static final long CANCEL_WAIT_MILLIS = 15_000;

    private final BackendRegistry registry;
    private final RunLimits limits;
    private final boolean holds;
    private final Object lock = new Object();
    private final Map<String, OperationRecord> creations = new LinkedHashMap<>();
    private final Map<String, Run> runs = new LinkedHashMap<>();
    private final ExecutorService executor;
    /** Runs that are not yet terminal. Guarded by {@link #lock}. */
    private int active;
    private boolean shutdown;

    HostRuns(BackendRegistry registry, RunLimits limits, boolean holds) {
        this.registry = registry;
        this.limits = limits;
        this.holds = holds;
        AtomicInteger names = new AtomicInteger();
        ThreadFactory threads = task -> {
            Thread thread = new Thread(task, "kestrel-run-" + names.incrementAndGet());
            thread.setDaemon(true);
            return thread;
        };
        // Admission bounds the runs that are not terminal to maxConcurrentRuns, so a thread is always free for an admitted run.
        this.executor = new ThreadPoolExecutor(
                limits.maxConcurrentRuns(), limits.maxConcurrentRuns(), 0L, TimeUnit.MILLISECONDS, new java.util.concurrent.LinkedBlockingQueue<>(), threads);
    }

    boolean holds() {
        return holds;
    }

    // ---- create ---------------------------------------------------------------------------------------------------------

    /**
     * Creates a run, once per key. The same key and an equal definition returns the recorded operation (and the one run); a
     * different definition under the key is refused; a refusal creates no record. The run is admitted and recorded, then
     * started: whatever happens to its execution is its own outcome, never a failure of the creation.
     */
    RemoteProto.Operation create(String key, RemoteScenarios.Plan plan) {
        if (key.isBlank()) {
            throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT, "an idempotency key is required");
        }
        Run run;
        RemoteProto.Operation operation;
        synchronized (lock) {
            OperationRecord existing = creations.get(key);
            if (existing != null) {
                if (!existing.fingerprint().equals(plan.fingerprint())) {
                    throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST,
                            "the idempotency key '" + key + "' was used for a different scenario definition; nothing was changed");
                }
                return existing.operation();
            }
            if (shutdown) {
                throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INFRASTRUCTURE, "the host is shutting down; no run was created");
            }
            if (creations.size() >= limits.maxRunsPerPrincipal()) {
                throw RemoteErrors.refusal(RemoteProto.ErrorDetail.newBuilder()
                        .setKind(RemoteProto.ErrorKind.ERROR_KIND_RESOURCE_EXHAUSTED)
                        .setHint("this principal has created " + creations.size() + " runs, the host's lifetime limit; runs are never "
                                + "evicted, so a new key is refused (the limit is per host lifetime)")
                        .build());
            }
            if (active >= limits.maxConcurrentRuns()) {
                throw RemoteErrors.refusal(RemoteProto.ErrorDetail.newBuilder()
                        .setKind(RemoteProto.ErrorKind.ERROR_KIND_RESOURCE_EXHAUSTED)
                        .setRetryable(true)
                        .setHint(active + " runs are active, the concurrent limit; nothing was created, retry with the same key "
                                + "once one has ended")
                        .build());
            }
            run = new Run("run-" + UUID.randomUUID(), plan);
            runs.put(run.id, run);
            active++;
            OperationRecord record = new OperationRecord(key, plan.fingerprint());
            operation = record.settle(RemoteProto.Operation.newBuilder()
                    .setIdempotencyKey(key)
                    .setState(RemoteProto.OperationState.SUCCEEDED)
                    .setCreateRun(RemoteProto.CreateRunResult.newBuilder().setRunId(run.id))
                    .build());
            creations.put(key, record);
        }
        Run started = run;
        try {
            executor.execute(() -> execute(started));
        } catch (RejectedExecutionException closed) {
            started.finish(RemoteScenarios.infrastructure("the host stopped before the run could start"));
        }
        return operation;
    }

    // ---- reads and signals -------------------------------------------------------------------------------------------

    RemoteProto.Run get(String runId) {
        return find(runId).snapshot();
    }

    /**
     * The external workload says it is done. A claim of the caller about its own traffic, never evidence about the backend.
     * Idempotent by state; a terminal run is returned unchanged, and a run with no external workload refuses it.
     */
    RemoteProto.Run signal(String runId, String barrier) {
        Run run = find(runId);
        if (!run.plan.externalWorkload()) {
            throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT,
                    "the run has no external workload, so there is nothing to signal");
        }
        if (barrier.isEmpty()) {
            run.signal();
        } else if (run.plan.barriers().contains(barrier)) {
            run.signalBarrier(barrier);
        } else {
            throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT,
                    "the run's definition awaits no external barrier named '" + barrier + "' (it awaits " + run.plan.barriers() + ")");
        }
        return run.snapshot();
    }

    /**
     * Cancels a run that is not terminal and waits, bounded, for it to end; a terminal run is returned unchanged. If the run
     * does not end within the bound its state is returned as it stands, and the caller reads it again.
     */
    RemoteProto.Run cancel(String runId) {
        Run run = find(runId);
        run.requestCancel();
        run.awaitTerminal(CANCEL_WAIT_MILLIS);
        return run.snapshot();
    }

    private Run find(String runId) {
        synchronized (lock) {
            Run run = runs.get(runId);
            if (run == null) {
                throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_NOT_FOUND, "no such run, or not yours");
            }
            return run;
        }
    }

    // ---- execution -------------------------------------------------------------------------------------------------------

    private void execute(Run run) {
        if (!run.beginRunning(Thread.currentThread())) {
            return;
        }
        RemoteProto.RunOutcome outcome;
        try {
            WorkloadDriver driver = endpoints -> {
                run.publish(endpoints.addresses());
                run.awaitSignal();
                return new ExternalWorkloadDone();
            };
            ExternalSignals signals = (name, max) -> run.awaitBarrier(name, max);
            ExecuteScenario executing = run.plan.externalWorkload()
                    ? KestrelBootstrap.executeScenarioOn(registry, run.plan.backend(), run.plan.options(), driver, signals)
                    : KestrelBootstrap.executeScenarioOn(registry, run.plan.backend(), run.plan.options());
            outcome = RemoteScenarios.toWire(executing.run(run.plan.scenario(), run.progress).outcome());
        } catch (IllegalArgumentException refused) {
            // The registry or the backend refused its name or options: nothing ran, and the definition is what is wrong.
            outcome = RemoteScenarios.toWire(new ScenarioOutcome.Invalid("the backend refused the definition: " + refused.getMessage()));
        } catch (BackendError.Closed closed) {
            outcome = RemoteScenarios.toWire(new ScenarioOutcome.Cancelled("the host's registry closed: " + closed.getMessage()));
        } catch (RuntimeException | Error failure) {
            outcome = RemoteScenarios.infrastructure("the run failed unexpectedly (" + failure.getClass().getSimpleName() + ": " + failure.getMessage() + ")");
        }
        run.finish(outcome);
        Thread.interrupted();
    }

    /** What an external workload reports: nothing but that the caller said it finished. It is a claim, not evidence. */
    private record ExternalWorkloadDone() implements WorkloadObservations {}

    /** Cancels every run that is not terminal and waits, bounded, for them to end. Called once as the host stops. */
    void shutdown() {
        List<Run> all;
        synchronized (lock) {
            shutdown = true;
            all = List.copyOf(runs.values());
        }
        for (Run run : all) {
            run.requestCancel();
        }
        for (Run run : all) {
            run.awaitTerminal(CANCEL_WAIT_MILLIS);
        }
        executor.shutdownNow();
    }

    // ---- one run -----------------------------------------------------------------------------------------------------------

    private final class Run {
        final String id;
        final RemoteScenarios.Plan plan;
        private RemoteProto.RunState state = RemoteProto.RunState.RUN_STATE_CREATED;
        private List<String> endpoints = List.of();
        private RemoteProto.RunOutcome outcome;
        private boolean signalled;
        private final java.util.TreeSet<String> barriers = new java.util.TreeSet<>();
        private Thread thread;
        /** What becomes of each step; the engine writes it while the run goes. */
        final StepProgress progress = StepProgress.create();
        private List<StepResult> finalSteps = List.of();

        Run(String id, RemoteScenarios.Plan plan) {
            this.id = id;
            this.plan = plan;
        }

        synchronized RemoteProto.Run snapshot() {
            RemoteProto.Run.Builder run = RemoteProto.Run.newBuilder().setRunId(id).setState(state).setWorkloadSignalled(signalled)
                    .addAllSignalledBarriers(barriers)
                    .addAllSteps(RemoteScenarios.stepsToWire(state == RemoteProto.RunState.RUN_STATE_TERMINAL ? finalSteps : progress.snapshot()));
            if (state == RemoteProto.RunState.RUN_STATE_RUNNING) {
                run.addAllBootstrapServers(endpoints);
            }
            if (state == RemoteProto.RunState.RUN_STATE_TERMINAL) {
                run.setOutcome(outcome);
            }
            return run.build();
        }

        /** Starts the run on {@code runner}; false if it is already over (it was cancelled before it started). */
        synchronized boolean beginRunning(Thread runner) {
            if (state != RemoteProto.RunState.RUN_STATE_CREATED) {
                return false;
            }
            state = RemoteProto.RunState.RUN_STATE_RUNNING;
            thread = runner;
            return true;
        }

        synchronized void publish(List<String> addresses) {
            if (state == RemoteProto.RunState.RUN_STATE_RUNNING) {
                endpoints = List.copyOf(addresses);
            }
        }

        /** Blocks until the caller signals, or the thread is interrupted (cancellation, the end of the run, the deadline). */
        synchronized void awaitSignal() throws InterruptedException {
            while (!signalled) {
                wait();
            }
        }

        /** Gives the external barrier {@code name}; given once, it stays given. */
        synchronized void signalBarrier(String name) {
            if (state != RemoteProto.RunState.RUN_STATE_TERMINAL && barriers.add(name)) {
                notifyAll();
            }
        }

        /** Waits at most {@code max} for the barrier; true once it has been given. An interrupt ends the wait. */
        synchronized boolean awaitBarrier(String name, java.time.Duration max) throws InterruptedException {
            long limit = System.nanoTime() + max.toNanos();
            while (!barriers.contains(name)) {
                long remaining = limit - System.nanoTime();
                if (remaining <= 0) {
                    return false;
                }
                TimeUnit.NANOSECONDS.timedWait(this, remaining);
            }
            return true;
        }

        synchronized void signal() {
            if (state != RemoteProto.RunState.RUN_STATE_TERMINAL && !signalled) {
                signalled = true;
                notifyAll();
            }
        }

        /** Ends the run once, with its outcome; a second call changes nothing. */
        void finish(RemoteProto.RunOutcome result) {
            // The slot is released in the same critical section that makes the run terminal, so a reader that sees the run
            // as terminal can never find its slot still taken. The host's lock is taken first and the run's monitor second,
            // the order shutdown() already uses, so the two can never wait for each other.
            synchronized (lock) {
                synchronized (this) {
                    if (finishLocked(result)) {
                        active--;
                    }
                }
            }
        }

        private boolean finishLocked(RemoteProto.RunOutcome result) {
            if (state == RemoteProto.RunState.RUN_STATE_TERMINAL) {
                return false;
            }
            state = RemoteProto.RunState.RUN_STATE_TERMINAL;
            outcome = result;
            // What the steps came to is as final as the outcome: a step still pending was never reached.
            progress.finish();
            finalSteps = progress.snapshot();
            endpoints = List.of();
            thread = null;
            notifyAll();
            return true;
        }

        /** Cancels the run if it is not over: before it starts it ends at once, while it runs its thread is interrupted. */
        void requestCancel() {
            // Host lock first, then the run's monitor (see finish): a run cancelled before it started releases its slot as it
            // becomes terminal.
            synchronized (lock) {
                synchronized (this) {
                    if (state == RemoteProto.RunState.RUN_STATE_RUNNING) {
                        // Interrupted under the monitor, so it can never reach a thread that went back to the pool.
                        thread.interrupt();
                    } else if (state == RemoteProto.RunState.RUN_STATE_CREATED) {
                        // Decided under the same monitor that starts a run, so a run is either cancelled or started, never both.
                        if (finishLocked(RemoteProto.RunOutcome.newBuilder()
                                .setKind(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_CANCELLED)
                                .setDetail("cancelled before the run started")
                                .build())) {
                            active--;
                        }
                    }
                }
            }
        }

        synchronized void awaitTerminal(long millis) {
            long limit = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(millis);
            try {
                while (state != RemoteProto.RunState.RUN_STATE_TERMINAL) {
                    long remaining = limit - System.nanoTime();
                    if (remaining <= 0) {
                        return;
                    }
                    TimeUnit.NANOSECONDS.timedWait(this, remaining);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
