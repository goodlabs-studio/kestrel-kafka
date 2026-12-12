// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import studio.goodlabs.kafka.kestrel.application.port.in.ExecuteScenario;
import studio.goodlabs.kafka.kestrel.application.port.in.StepProgress;
import studio.goodlabs.kafka.kestrel.application.service.ExternalWorkloadControl;
import studio.goodlabs.kafka.kestrel.domain.outcome.StepResult;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.bootstrap.BackendRegistry;
import studio.goodlabs.kafka.kestrel.api.spi.KestrelBootstrap;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import studio.goodlabs.kafka.kestrel.domain.outcome.EvidenceExport;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.scenario.ElapsedIntervals;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioResult;
import studio.goodlabs.kafka.kestrel.host.RunLimits;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;

/**
 * The runs of a host (D9): a run is a resource of its own, owned by the principal, executed by the step engine on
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
    private final studio.goodlabs.kafka.kestrel.api.ManagedExecutorRegistry managed;
    private final Object lock = new Object();
    private final Map<String, OperationRecord> creations = new LinkedHashMap<>();
    private final Map<String, Run> runs = new LinkedHashMap<>();
    private final ExecutorService executor;
    /** Runs that are not yet terminal. Guarded by {@link #lock}. */
    private int active;
    private long evidenceReserved;
    private boolean shutdown;

    HostRuns(BackendRegistry registry, RunLimits limits, boolean holds) {
        this(registry, limits, holds, studio.goodlabs.kafka.kestrel.api.ManagedExecutorRegistry.empty());
    }

    HostRuns(BackendRegistry registry, RunLimits limits, boolean holds, studio.goodlabs.kafka.kestrel.api.ManagedExecutorRegistry managed) {
        this.managed = managed;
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
    RemoteProto.Operation create(String key, RemoteScenarios.Launch launch) {
        if (key.isBlank()) {
            throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT, "an idempotency key is required");
        }
        Run run;
        RemoteProto.Operation operation;
        synchronized (lock) {
            OperationRecord existing = creations.get(key);
            if (existing != null) {
                if (!existing.fingerprint().equals(launch.fingerprint())) {
                    throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST,
                            "the idempotency key '" + key + "' was used for a different scenario definition or execution target; nothing was changed");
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
            if (launch.retainEvidence() && evidenceReserved + RunEvidenceArchive.MAX_BYTES > RunEvidenceArchive.HOST_BYTES) {
                throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_RESOURCE_EXHAUSTED, "terminal evidence quota exhausted; no run created");
            }
            run = new Run("run-" + UUID.randomUUID(), launch);
            if (launch.retainEvidence()) evidenceReserved += RunEvidenceArchive.MAX_BYTES;
            runs.put(run.id, run);
            active++;
            OperationRecord record = new OperationRecord(key, launch.fingerprint());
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
            started.finish(new ScenarioResult(new ScenarioOutcome.InfrastructureError("the host stopped before the run could start"), Optional.empty()));
        }
        return operation;
    }

    /**
     * The retained operation of a run creation (#205): a read that creates and reruns nothing. An unknown key is the one
     * {@code NOT_FOUND} every unknown or unauthorised lookup gets; the caller has been authenticated as the principal before.
     */
    RemoteProto.Operation operationOfCreation(String key) {
        synchronized (lock) {
            OperationRecord record = creations.get(key);
            if (record == null) {
                throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_NOT_FOUND, "no such operation, or not yours");
            }
            return record.operation();
        }
    }

    // ---- reads and signals -------------------------------------------------------------------------------------------

    RemoteProto.Run get(String runId) {
        return find(runId).snapshot();
    }

    /**
     * The evidence of a terminal run as one document (D7-18). A run still going exports nothing and says to retry: the document
     * is made when the run ends and never changes, so it can never be a view of something half done.
     */
    RemoteProto.RunReportExport export(String runId) {
        Run run = find(runId);
        byte[] document = run.exportDocument();
        if (document == null) {
            throw RemoteErrors.refusal(RemoteProto.ErrorDetail.newBuilder()
                    .setKind(RemoteProto.ErrorKind.ERROR_KIND_BUSY).setRetryable(true)
                    .setHint("the run is not terminal; its evidence is exported once it has ended").build());
        }
        return run.exportClaims(RemoteProto.RunReportExport.newBuilder().setSchema(EvidenceExport.SCHEMA)
                .setDocument(com.google.protobuf.ByteString.copyFrom(document))).build();
    }

    /**
     * Streams the run's events to {@code call} from {@code after} (D9-09, D9-10): admitted or refused before anything is sent,
     * then replayed from the retained window and followed live on a thread of its own until the terminal event, which is the
     * last and ends the stream. A stream that cannot go on (the cursor fell out of the window, the call was cancelled) ends
     * without a terminal event: it is never a result.
     */
    void stream(String runId, java.util.OptionalLong after, io.grpc.stub.ServerCallStreamObserver<RemoteProto.RunEvent> call) {
        Run run = find(runId);
        long first = run.openStream(after);
        ReadyGate gate = new ReadyGate();
        call.setOnCancelHandler(gate::cancel);
        call.setOnReadyHandler(gate::ready);
        java.util.concurrent.atomic.AtomicBoolean released = new java.util.concurrent.atomic.AtomicBoolean();
        // The slot is released before the client can see the stream end, so a client that opens another the moment one ends is admitted.
        Runnable release = () -> {
            if (released.compareAndSet(false, true)) {
                run.closeStream();
            }
        };
        Thread streamer = new Thread(() -> {
            long next = first;
            try {
                while (true) {
                    if (gate.cancelled()) {
                        return;
                    }
                    RemoteProto.RunEvent event = run.awaitEvent(next, 100);
                    if (event == null) {
                        continue;
                    }
                    if (event.getSequence() == 0) {
                        release.run();
                        call.onCompleted();
                        return;
                    }
                    if (!gate.awaitReady(call::isReady)) {
                        return;
                    }
                    call.onNext(event);
                    next++;
                    if (event.hasTerminal()) {
                        release.run();
                        call.onCompleted();
                        return;
                    }
                }
            } catch (io.grpc.StatusRuntimeException lost) {
                release.run();
                call.onError(lost);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            } catch (RuntimeException failure) {
                release.run();
                call.onError(RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INFRASTRUCTURE,
                        "the run stream failed unexpectedly: " + failure.getClass().getSimpleName()));
            } finally {
                release.run();
            }
        }, "kestrel-run-stream");
        streamer.setDaemon(true);
        streamer.start();
    }

    /** The run after a signal, and whether the signal changed it: an exact replay of what already stands changes nothing. */
    record Signalled(RemoteProto.Run run, boolean admitted, RemoteProto.ResumeWaitOutcome resumeWait) {}

    /**
     * A claim of the external workload about its own traffic, never evidence about the backend. Idempotent by state: a signal that
     * already stands is a replay, which changes nothing and is reported as one. A run with no external workload, and a managed run,
     * refuse it. {@code awaitResumeMillis} (checkpoint arrival only, already validated against the limit) waits, after the arrival is
     * admitted, until the engine grants resume for the checkpoint, the run ends or is cancelled, or the time is up, and answers with
     * the run as it stands: state based, a timeout is an ordinary answer.
     */
    Signalled signal(String runId, String barrier, String checkpoint, RemoteProto.WorkloadReport report,
            RemoteProto.ActorCompletionReport actorReport, RemoteProto.InterventionReceipt receipt, long awaitResumeMillis) {
        Run run = find(runId);
        if (run.launch.managed().isPresent()) {
            throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT,
                    "a managed run is executed by its provider and accepts no external signal, report or receipt");
        }
        if (run.bound != null) {
            throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT,
                    "a bound run is executed by its consumer's registered operations over the binding session and accepts no external signal, report or receipt");
        }
        if (!run.plan.externalWorkload()) {
            throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT,
                    "the run has no external workload, so there is nothing to signal");
        }
        if (checkpoint != null) {
            // Whether this call changed the run is decided inside the one serialized admission that changes it, never by comparing run state.
            boolean admitted = run.arriveCheckpoint(checkpoint, receipt);
            var wait = awaitResumeMillis > 0 ? run.awaitResumed(checkpoint, awaitResumeMillis) : RemoteProto.ResumeWaitOutcome.RESUME_WAIT_OUTCOME_NOT_REQUESTED;
            return new Signalled(run.snapshot(), admitted, wait);
        }
        WorkloadObservations domainReport = null;
        if (report != null) {
            if (!run.plan.readsReport()) {
                throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT,
                        "no assertion of this run reads a workload report, so it is not accepted");
            }
            domainReport = RemoteScenarios.report(report);
        }
        final boolean admitted;
        if (barrier.isEmpty()) {
            admitted = run.signalFinal(report, domainReport, actorReport);
        } else if (run.plan.barriers().contains(barrier)) {
            admitted = run.signalBarrier(barrier);
        } else {
            throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT,
                    "the run's definition awaits no external barrier named '" + barrier + "' (it awaits " + run.plan.barriers() + ")");
        }
        return new Signalled(run.snapshot(), admitted, RemoteProto.ResumeWaitOutcome.RESUME_WAIT_OUTCOME_NOT_REQUESTED);
    }

    /**
     * Why a wait for resume ends, from the three facts that can end it, or null while none has. The one resolution rule: a grant
     * stands; otherwise an admitted cancellation outranks the run's end, because a cancelled run becomes terminal moments later and a
     * waiter that wakes after both must not report the end as if nothing had asked for it; RUN_ENDED is only for a run that ended
     * with no cancellation admitted. Pure, so the same facts always give the same answer whichever happened first.
     */
    static RemoteProto.ResumeWaitOutcome resumeWaitDecision(boolean granted, boolean cancellationAdmitted, boolean runEnded) {
        if (granted) return RemoteProto.ResumeWaitOutcome.RESUME_WAIT_OUTCOME_RESUME_GRANTED;
        if (cancellationAdmitted) return RemoteProto.ResumeWaitOutcome.RESUME_WAIT_OUTCOME_CANCELLED;
        if (runEnded) return RemoteProto.ResumeWaitOutcome.RESUME_WAIT_OUTCOME_RUN_ENDED;
        return null;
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

    RemoteProto.RunEvidencePage readEvidence(RemoteProto.ReadRunEvidenceRequest request) {
        return find(request.getRunId()).readEvidence(request);
    }

    /** The binding session of a bound run, for the stream a consumer opens: any other run, or one that is not this principal's, is the one NOT_FOUND. */
    BoundSession boundSession(String runId) {
        Run run = find(runId);
        if (run.bound == null) {
            throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_NOT_FOUND, "no such run, or not yours");
        }
        return run.bound;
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
        ScenarioResult result;
        try {
            if (run.bound != null) {
                result = executeBound(run);
            } else if (run.launch.managed().isPresent()) {
                result = executeManaged(run);
            } else {
                ExecuteScenario executing = run.plan.externalWorkload()
                        ? KestrelBootstrap.executeScenarioOn(registry, run.launch.target().backend(), run.launch.target().options(), run.control, run.control, run::backendIdentified)
                        : KestrelBootstrap.executeScenarioOn(registry, run.launch.target().backend(), run.launch.target().options(), run::backendIdentified);
                result = executing.run(run.launch.scenario(), run.progress);
            }
        } catch (IllegalArgumentException refused) {
            // The registry or the backend refused its name or options: nothing ran, and the definition is what is wrong.
            result = new ScenarioResult(new ScenarioOutcome.Invalid("the backend refused the definition: " + refused.getMessage()), Optional.empty());
        } catch (BackendError.Closed closed) {
            result = new ScenarioResult(new ScenarioOutcome.Cancelled("the host's registry closed: " + closed.getMessage()), Optional.empty());
        } catch (RuntimeException | Error failure) {
            result = new ScenarioResult(new ScenarioOutcome.InfrastructureError(
                    "the run failed unexpectedly (" + failure.getClass().getSimpleName() + ": " + failure.getMessage() + ")"), Optional.empty());
        }
        try {
            run.finish(result);
        } finally {
            Thread.interrupted();
        }
    }

    /**
     * The provider is the client: the same admission and driver as the Java API run the plan on the run's own thread, so order,
     * checkpoints, receipt admission, independent witnesses and the verdict are the engine's. A plan the provider cannot execute
     * ends the run UNSUPPORTED before any backend exists. No consumer completion is ever awaited.
     */
    private ScenarioResult executeManaged(Run run) {
        var reference = run.launch.managed().orElseThrow().reference();
        var target = run.launch.target();
        var options = new studio.goodlabs.kafka.kestrel.api.ExecutionTarget(
                target.backend(), target.options(), Optional.of(target.endpoints()), target.security());
        var executor = managed.create(reference);
        var refusal = ManagedCompletions.admit(run.plan.definition(), options, executor);
        if (refusal.isPresent()) return new ScenarioResult(refusal.get(), Optional.empty());
        var plan = run.plan.actorWorkload().orElseThrow();
        var driver = studio.goodlabs.kafka.kestrel.api.ManagedActorExecution.driver(plan, executor, run::managedCompleted);
        return KestrelBootstrap.executeScenarioOn(registry, target.backend(), target.options(), driver, run::backendIdentified).run(run.launch.scenario(), run.progress);
    }

    /**
     * The consumer is the client: the one admission and the one driver of the engine invoke its registered operations over the binding session, and the
     * engine owns order, checkpoints, faults, independent witnesses and the verdict. A definition with no typed plan, or a plan the declaration cannot
     * perform, ends the run UNSUPPORTED at PREFLIGHT before the consumer is awaited, and nothing is provisioned until the consumer has attached.
     */
    private ScenarioResult executeBound(Run run) {
        var bound = run.bound;
        var declaration = run.launch.bound().orElseThrow();
        var target = run.launch.target();
        var options = new studio.goodlabs.kafka.kestrel.api.ExecutionTarget(
                target.backend(), target.options(), Optional.of(target.endpoints()), target.security());
        var refusal = BindingDeclarations.admit(run.plan.definition(), options, declaration);
        if (refusal.isPresent()) return new ScenarioResult(refusal.get(), Optional.empty());
        bound.started();
        try {
            var attached = bound.lane().command(new BindingMachine.In.AwaitAttach());
            var resolved = attached.get();
            if (resolved instanceof BindingMachine.Resolved.Ended ended) return new ScenarioResult(BindingOutcomes.of(ended.ending()), Optional.empty());
        } catch (java.util.concurrent.ExecutionException failed) {
            return new ScenarioResult(new ScenarioOutcome.InfrastructureError("the binding session failed before it attached: " + failed.getCause()), Optional.empty());
        } catch (InterruptedException interrupted) {
            // Cancelled (or the host shutting down) before the consumer attached: nothing was provisioned and nothing is held.
            bound.lane().submit(bound.cancelRequested() ? new BindingMachine.In.CancelRequested() : new BindingMachine.In.RunDeadline());
            Thread.currentThread().interrupt();
            return new ScenarioResult(new ScenarioOutcome.Cancelled("cancelled before the consumer attached"), Optional.empty());
        }
        var plan = run.plan.actorWorkload().orElseThrow();
        var binding = new RemoteOperationBinding(bound, plan);
        var driver = studio.goodlabs.kafka.kestrel.api.ManagedActorExecution.consumerDriver(plan, binding, declaration.interventions(), run.id,
                run.plan.scenario().deadline(), run.lane(), run::managedCompleted);
        return KestrelBootstrap.executeScenarioOn(registry, target.backend(), target.options(), driver, run::backendIdentified).run(run.launch.scenario(), run.progress);
    }

    private record FinalClaim(RemoteProto.WorkloadReport legacy, RemoteProto.ActorCompletionReport actors) {}

    /** Stops admission without affecting reconciliation of already recorded creation keys. */
    void seal() {
        synchronized (lock) {
            shutdown = true;
        }
    }

    /** Cancel all runs, then wait for actual executor termination under one shutdown budget. */
    void shutdown() {
        List<Run> all;
        synchronized (lock) {
            shutdown = true;
            all = List.copyOf(runs.values());
        }
        for (Run run : all) {
            run.requestCancel();
            // a consumer that does not answer must not hold the host's shutdown: it is told to stop and is not waited for
            if (run.bound != null) run.bound.lane().submit(new BindingMachine.In.HostClosing());
        }
        // requestCancel has already interrupted active runners. shutdownNow would interrupt them a second
        // time, possibly while restoring. Queued runs are terminal and beginRunning will refuse them.
        executor.shutdown();
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(CANCEL_WAIT_MILLIS);
        boolean interrupted = Thread.interrupted();
        try {
            while (!executor.isTerminated()) {
                long remaining = deadline - System.nanoTime();
                if (remaining <= 0) {
                    throw new IllegalStateException("scenario executor survived host shutdown");
                }
                try {
                    executor.awaitTermination(remaining, TimeUnit.NANOSECONDS);
                } catch (InterruptedException e) {
                    interrupted = true;
                }
            }
            synchronized (lock) {
                if (active != 0) throw new IllegalStateException(active + " run(s) never published a terminal result");
            }
        } finally {
            if (interrupted) Thread.currentThread().interrupt();
        }
    }

    // ---- one run -----------------------------------------------------------------------------------------------------------

    private final class Run {
        final String id;
        final RemoteScenarios.Plan plan;
        final RemoteScenarios.Launch launch;
        private RemoteProto.RunState state = RemoteProto.RunState.RUN_STATE_CREATED;
        private RemoteProto.RunOutcome outcome;
        private boolean cancellationRequested;
        private final ExternalWorkloadControl<FinalClaim> control;
        /** The binding session of a run whose operations a remote consumer performs; null for every other run. */
        final BoundSession bound;
        /** Retained wire representations for export only; the shared control owns completion admission. */
        private RemoteProto.WorkloadReport report;
        private RemoteProto.ActorCompletionReport actorReport;
        private final Map<String, RemoteProto.InterventionReceipt> interventionReceipts = new LinkedHashMap<>();
        private Thread thread;
        /** The retained window of the run's events, oldest first; the sequence of the last one issued. Guarded by this monitor. */
        private final List<RemoteProto.RunEvent> events = new java.util.ArrayList<>();
        private long lastSequence;
        private int streams;
        private RemoteProto.EvidenceReference finalEvidence;
        private RunEvidenceArchive archive;
        private RemoteProto.RunVariantSelection finalSelection;
        private byte[] exportDocument;
        /** What becomes of each step; the engine writes it while the run goes. */
        final StepProgress progress = StepProgress.create();
        private List<StepResult> finalSteps = List.of();
        private int publishedStepChanges;

        /**
         * The implementation version of the backend this run created, once it has: told by the run's own thread as soon as the backend
         * exists. Empty until then and when the backend states it does not know it; the host never invents one.
         */
        private volatile Optional<String> backendVersion = Optional.empty();

        void backendIdentified(Optional<String> version) {
            backendVersion = version;
        }

        /** What the run executed on: the backend the target named, and the version that backend reports once the run has created it. */
        RemoteProto.ExecutionProvenance executionProvenance() {
            var wire = launch.provenance().toBuilder();
            backendVersion.ifPresent(wire::setImplementationVersion);
            return wire.build();
        }

        Run(String id, RemoteScenarios.Launch launch) {
            this.id = id;
            this.launch = launch;
            this.plan = launch.plan();
            control = new ExternalWorkloadControl<>(this, plan.scenario().compatibility().client(), plan.barriers(), ElapsedIntervals.totalMillis(plan.actorWorkload()), change -> {
                if (change instanceof ExternalWorkloadControl.EndpointsPublished published) {
                    append(RemoteProto.RunEvent.newBuilder().setEndpointsPublished(
                            RemoteProto.EndpointsPublished.newBuilder().addAllBootstrapServers(published.addresses())));
                } else if (change instanceof ExternalWorkloadControl.CompletionAccepted) {
                    append(RemoteProto.RunEvent.newBuilder().setCompletionAccepted(RemoteProto.CompletionAccepted.getDefaultInstance()));
                } else if (change instanceof ExternalWorkloadControl.CheckpointChanged checkpoint) {
                    append(RemoteProto.RunEvent.newBuilder().setWorkloadCheckpointChanged(
                            RemoteProto.WorkloadCheckpointChanged.newBuilder().setName(checkpoint.name()).setResumed(checkpoint.resumed())));
                } else if (change instanceof ExternalWorkloadControl.BarrierSignalled barrier) {
                    append(RemoteProto.RunEvent.newBuilder().setBarrierSignalled(RemoteProto.BarrierSignalled.newBuilder().setName(barrier.name())));
                }
            });
            this.bound = launch.bound().isEmpty() ? null : new BoundSession(id, plan.actorWorkload().orElse(null), launch.actorWorkload(), launch.bound().get(),
                    limits.binding(), plan.scenario().deadline().toMillis(), this::bindingEvent, this::snapshot);
            progress.onChange(step -> publishStepChanges());
            if (launch.retainEvidence()) progress.onJudgedEvidence(e -> capture(e));
            append(RemoteProto.RunEvent.newBuilder()
                    .setStateChanged(RemoteProto.RunStateChanged.newBuilder().setState(RemoteProto.RunState.RUN_STATE_CREATED)));
        }

        /**
         * The typed completion the provider actually produced, retained for the terminal evidence path after the engine admitted
         * it and the session closed cleanly. An unexportable receipt fails the run rather than being dropped or approximated.
         */
        void managedCompleted(studio.goodlabs.kafka.kestrel.domain.scenario.ActorReportContract.Completion completion) {
            var wire = ManagedCompletions.encode(plan.actorWorkload().orElseThrow(), completion);
            synchronized (this) { actorReport = wire; }
        }

        /** What the engine's lane did (a checkpoint reached or resumed, an intervention recorded), as the events an external run records. */
        studio.goodlabs.kafka.kestrel.api.ManagedActorExecution.Lane lane() {
            return new studio.goodlabs.kafka.kestrel.api.ManagedActorExecution.Lane() {
                @Override public void arrived(String checkpoint) {
                    append(RemoteProto.RunEvent.newBuilder().setWorkloadCheckpointChanged(RemoteProto.WorkloadCheckpointChanged.newBuilder().setName(checkpoint)));
                }
                @Override public void resumed(String checkpoint) {
                    append(RemoteProto.RunEvent.newBuilder().setWorkloadCheckpointChanged(RemoteProto.WorkloadCheckpointChanged.newBuilder().setName(checkpoint).setResumed(true)));
                }
                @Override public void interventionRecorded(String checkpoint) {
                    append(RemoteProto.RunEvent.newBuilder().setInterventionRecorded(RemoteProto.InterventionRecorded.newBuilder().setCheckpoint(checkpoint)));
                }
            };
        }

        /** What the binding session did, recorded in the order the session's lane decided it. */
        private void bindingEvent(BindingMachine.Ev event) {
            var wire = RemoteProto.RunEvent.newBuilder();
            if (event instanceof BindingMachine.Ev.Attached e) wire.setBindingAttached(RemoteProto.SessionAttached.newBuilder().setEpoch(e.epoch()).setConsumerInstanceId(e.consumer()));
            else if (event instanceof BindingMachine.Ev.Lost e) wire.setBindingLost(RemoteProto.SessionLost.newBuilder().setEpoch(e.epoch()).setState(e.phase().name()).setCause(e.cause()));
            else if (event instanceof BindingMachine.Ev.Reattached e) wire.setBindingReattached(RemoteProto.SessionReattached.newBuilder().setEpoch(e.epoch()).setConsumerInstanceId(e.consumer()));
            else if (event instanceof BindingMachine.Ev.Sent e) wire.setInvocationSent(RemoteProto.InvocationSent.newBuilder().setSubjectId(e.subject()).setDelivery(e.delivery()).setEpoch(e.epoch()));
            else if (event instanceof BindingMachine.Ev.Admitted e) wire.setReceiptAdmitted(RemoteProto.ReceiptAdmitted.newBuilder().setSubjectId(e.subject()).setEpoch(e.epoch()));
            else if (event instanceof BindingMachine.Ev.Acked e) wire.setDeliveryAcked(RemoteProto.DeliveryAcked.newBuilder().setSubjectId(e.subject()).setDelivery(e.delivery()).setEpoch(e.epoch()));
            else if (event instanceof BindingMachine.Ev.Late e) wire.setReceiptLate(RemoteProto.ReceiptLate.newBuilder().setSubjectId(e.subject()).setEpoch(e.epoch()).setReason(e.reason()));
            else if (event instanceof BindingMachine.Ev.Unknown e) wire.setInvocationUnknown(RemoteProto.InvocationUnknown.newBuilder().setSubjectId(e.subject()).setReason(e.reason()));
            else return;
            append(wire);
        }

        private void capture(studio.goodlabs.kafka.kestrel.domain.assertion.Evidence evidence) {
            RunEvidenceArchive captured = RunEvidenceArchive.capture(evidence, report);
            synchronized (this) {
                if (state != RemoteProto.RunState.RUN_STATE_TERMINAL) archive = captured;
            }
        }

        private RemoteProto.Run snapshotForEvidence() {
            var builder = RemoteProto.Run.newBuilder().setRunId(id).setProvenance(plan.provenance())
                    .setExecution(executionProvenance()).setOutcome(outcome);
            if (finalEvidence != null) builder.setEvidence(finalEvidence);
            return builder.build();
        }

        synchronized RemoteProto.RunEvidencePage readEvidence(RemoteProto.ReadRunEvidenceRequest request) {
            if (state != RemoteProto.RunState.RUN_STATE_TERMINAL) {
                throw RemoteErrors.refusal(RemoteProto.ErrorDetail.newBuilder().setKind(RemoteProto.ErrorKind.ERROR_KIND_BUSY)
                        .setRetryable(true).setHint("run is not terminal").build());
            }
            return archive.page(request, snapshot());
        }

        /** The journal is authoritative even when a progress notification is still in flight. */
        private synchronized void publishStepChanges() {
            for (StepResult step : progress.changesSince(publishedStepChanges)) {
                append(RemoteProto.RunEvent.newBuilder()
                        .setStepChanged(RemoteScenarios.stepsToWire(List.of(step)).get(0)));
                publishedStepChanges++;
            }
        }

        /** Records an event under the next sequence, dropping the oldest beyond the window. */
        synchronized void append(RemoteProto.RunEvent.Builder event) {
            events.add(event.setSequence(++lastSequence).build());
            while (events.size() > limits.maxRunEvents()) {
                events.remove(0);
            }
            notifyAll();
        }

        /**
         * Admits a stream from {@code after} (events strictly after it; empty: from the first event): refused if the cursor is
         * beyond the last event, older than the retained window, or the run already has its streams. Returns the sequence to
         * read next.
         */
        synchronized long openStream(java.util.OptionalLong after) {
            long next = after.isPresent() ? after.getAsLong() + 1 : 1;
            if (after.isPresent() && after.getAsLong() > lastSequence) {
                throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT,
                        "after_sequence " + after.getAsLong() + " is beyond the last event (" + lastSequence + "): no such cursor was issued");
            }
            long oldest = events.get(0).getSequence();
            if (next < oldest) {
                throw lost(after.orElse(0), oldest);
            }
            if (streams >= limits.maxStreamsPerRun()) {
                throw RemoteErrors.refusal(RemoteProto.ErrorDetail.newBuilder()
                        .setKind(RemoteProto.ErrorKind.ERROR_KIND_RESOURCE_EXHAUSTED).setRetryable(true)
                        .setHint("the run already has " + streams + " event streams open, the limit; retry once one has ended").build());
            }
            streams++;
            return next;
        }

        synchronized void closeStream() {
            streams--;
        }

        private io.grpc.StatusRuntimeException lost(long requested, long oldest) {
            return RemoteErrors.refusal(RemoteProto.ErrorDetail.newBuilder()
                    .setKind(RemoteProto.ErrorKind.ERROR_KIND_OBSERVATION_LOST)
                    .setRequestedCursor(com.google.protobuf.ByteString.copyFrom(java.nio.ByteBuffer.allocate(Long.BYTES).putLong(requested).array()))
                    .setOldestRetainedCursor(com.google.protobuf.ByteString.copyFrom(java.nio.ByteBuffer.allocate(Long.BYTES).putLong(oldest).array()))
                    .setHint("the run keeps its last " + limits.maxRunEvents() + " events and the cursor is older than the oldest of them; "
                            + "events are never skipped silently").build());
        }

        /**
         * The event with sequence {@code next}, waiting at most {@code millis} for it; null if none came yet. Throws if it has
         * been dropped from the window meanwhile, and returns the end marker (an event with sequence 0) once the run is
         * terminal and every event has been read.
         */
        synchronized RemoteProto.RunEvent awaitEvent(long next, long millis) throws InterruptedException {
            long limit = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(millis);
            while (next > lastSequence) {
                if (state == RemoteProto.RunState.RUN_STATE_TERMINAL) {
                    return RemoteProto.RunEvent.getDefaultInstance();
                }
                long remaining = limit - System.nanoTime();
                if (remaining <= 0) {
                    return null;
                }
                TimeUnit.NANOSECONDS.timedWait(this, remaining);
            }
            long oldest = events.get(0).getSequence();
            if (next < oldest) {
                throw lost(next - 1, oldest);
            }
            return events.get((int) (next - oldest));
        }

        /** The export of the finished run, or null while it goes. */
        synchronized byte[] exportDocument() {
            return exportDocument;
        }

        synchronized RemoteProto.RunReportExport.Builder exportClaims(RemoteProto.RunReportExport.Builder export) {
            if (launch.actorBinding() != null) export.setActorBinding(launch.actorBinding()).setBindingDigest(launch.bindingDigest())
                    .addAllInterventionReceipts(interventionReceipts.values());
            if (actorReport != null) export.setActorReport(actorReport);
            return export;
        }

        synchronized RemoteProto.Run snapshot() {
            var lane = control.snapshot();
            RemoteProto.Run.Builder run = RemoteProto.Run.newBuilder().setRunId(id).setState(state).setWorkloadSignalled(lane.completed())
                    .setProvenance(plan.provenance()).setExecution(executionProvenance())
                    .addAllSignalledBarriers(lane.barriers())
                    .addAllWorkloadCheckpoints(lane.checkpoints())
                    .addAllArrivedWorkloadCheckpoints(lane.arrived())
                    .addAllResumedWorkloadCheckpoints(lane.resumed())
                    .addAllSteps(RemoteScenarios.stepsToWire(state == RemoteProto.RunState.RUN_STATE_TERMINAL ? finalSteps : progress.snapshot()));
            if (launch.actorBinding() != null) run.setActorBinding(launch.actorBinding()).setBindingDigest(launch.bindingDigest())
                    .addAllInterventionReceipts(interventionReceipts.values());
            if (actorReport != null) run.setActorReport(actorReport);
            if (state == RemoteProto.RunState.RUN_STATE_RUNNING) {
                run.addAllBootstrapServers(lane.addresses());
            }
            if (state == RemoteProto.RunState.RUN_STATE_TERMINAL) {
                run.setOutcome(outcome);
                if (finalEvidence != null) {
                    run.setEvidence(finalEvidence);
                }
                if (finalSelection != null) {
                    run.setSelection(finalSelection);
                }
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
            append(RemoteProto.RunEvent.newBuilder()
                    .setStateChanged(RemoteProto.RunStateChanged.newBuilder().setState(RemoteProto.RunState.RUN_STATE_RUNNING)));
            return true;
        }

        /** Translate transport refusal categories without keeping a second checkpoint state machine. */
        private RuntimeException refusal(ExternalWorkloadControl.Rejected bad) {
            var kind = switch (bad.reason()) {
                case INVALID -> RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT;
                case CONFLICT -> RemoteProto.ErrorKind.ERROR_KIND_ALREADY_EXISTS;
                case CANCELLED -> RemoteProto.ErrorKind.ERROR_KIND_CANCELLED;
            };
            return RemoteErrors.refusal(kind, bad.getMessage());
        }

        /** True when this call newly admitted the arrival; false for an exact replay. Decided by the lane's own admission, under the run's monitor. */
        synchronized boolean arriveCheckpoint(String name, RemoteProto.InterventionReceipt receipt) {
            ActorReports.receipt(launch.actorBinding(), name, receipt);
            try {
                boolean admitted = control.arrive(name);
                if (admitted && receipt != null) {
                    interventionReceipts.put(name, receipt);
                    append(RemoteProto.RunEvent.newBuilder().setInterventionRecorded(RemoteProto.InterventionRecorded.newBuilder().setCheckpoint(name)));
                }
                return admitted;
            } catch (ExternalWorkloadControl.Rejected bad) {
                // Preserve the existing checkpoint-arrival refusal category on cancellation.
                throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT, bad.getMessage());
            }
        }

        /** Waits, bounded, for the engine to grant resume for {@code name}; the lane and the events notify this monitor, so nothing is polled.
         * The answer says why the wait ended, and only a grant is a grant: it is decided here, in the same critical section as the check. */
        synchronized RemoteProto.ResumeWaitOutcome awaitResumed(String name, long millis) {
            long limit = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(millis);
            try {
                while (true) {
                    var decided = resumeWaitDecision(control.snapshot().resumed().contains(name), cancellationRequested,
                            state == RemoteProto.RunState.RUN_STATE_TERMINAL);
                    if (decided != null) return decided;
                    long remaining = limit - System.nanoTime();
                    if (remaining <= 0) return RemoteProto.ResumeWaitOutcome.RESUME_WAIT_OUTCOME_WAIT_EXPIRED;
                    TimeUnit.NANOSECONDS.timedWait(this, remaining);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return RemoteProto.ResumeWaitOutcome.RESUME_WAIT_OUTCOME_WAIT_INTERRUPTED;
            }
        }

        /** True when newly given; a late barrier on an ended run is a replay that cannot alter retained evidence. */
        synchronized boolean signalBarrier(String name) {
            if (state == RemoteProto.RunState.RUN_STATE_TERMINAL) return false;
            try { return control.signalBarrier(name); }
            catch (ExternalWorkloadControl.Rejected bad) { throw refusal(bad); }
        }

        /** True when this call newly admitted the completion; false for an identical replay. */
        synchronized boolean signalFinal(RemoteProto.WorkloadReport given, WorkloadObservations domain, RemoteProto.ActorCompletionReport actors) {
            if (launch.actorBinding() != null) {
                ActorReports.report(launch.actorWorkload(), actors);
                if (given != null) throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT, "actor and legacy reports cannot be combined");
            } else if (actors != null) {
                throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT, "actor report requires bound run");
            } else if (given == null && (control.snapshot().completed() || state == RemoteProto.RunState.RUN_STATE_TERMINAL)) {
                // An unbound legacy signal without a report is also used as an acknowledgement.
                return false;
            }
            // Decode and validate the entire claim before committing completion. No failed projection can mark a run complete.
            WorkloadObservations projected;
            try { projected = projectReport(domain, actors); }
            catch (IllegalArgumentException malformed) {
                throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT, "invalid workload report projection");
            }
            try {
                boolean admitted = control.complete(new FinalClaim(given, actors), projected);
                if (admitted) {
                    report = given;
                    actorReport = actors;
                }
                return admitted;
            } catch (ExternalWorkloadControl.Rejected bad) { throw refusal(bad); }
        }

        private WorkloadObservations projectReport(WorkloadObservations workloadReport, RemoteProto.ActorCompletionReport actorReport) {
            if(actorReport!=null) {
                var claims=new java.util.ArrayList<WorkloadObservations>();
                if(workloadReport!=null)claims.add(workloadReport);
                ProducerOutcomeReports.identities(actorReport).ifPresent(claims::add);
                ProducerOutcomeReports.domain(actorReport).ifPresent(claims::add);
                NativeConsumerReports.domain(actorReport).ifPresent(claims::add);
                OutstandingRequestReports.domain(actorReport).ifPresent(claims::add);
                ControllerReports.domain(actorReport).ifPresent(claims::add);
                ExternalNativeReports.domain(actorReport).ifPresent(claims::add);
                ExternalNativeReports.runtimeDomain(actorReport).ifPresent(claims::add);
                CoordinatorReports.domain(actorReport).ifPresent(claims::add);
                WireAcksReports.domain(actorReport).ifPresent(claims::add);
                TransactionResolutionReports.domain(actorReport).ifPresent(claims::add);
                NamedLogReadReports.domain(launch.actorWorkload(),actorReport).ifPresent(claims::add);
                ActorReadReports.domain(launch.actorWorkload(),actorReport).ifPresent(claims::add);
                ClientOperationReports.decode(actorReport).ifPresent(claims::add);
                ActorWireReports.domain(launch.actorWorkload(),actorReport).ifPresent(claims::add);
                ControlLaneReports.domain(actorReport).ifPresent(claims::add);
                BatchProduceReports.domain(actorReport).ifPresent(claims::add);
                KeyedReports.domain(actorReport).ifPresent(claims::add);
                LeaderEpochReports.domain(actorReport).ifPresent(claims::add);
                ProtocolExchangeReports.domain(launch.actorWorkload(),actorReport).ifPresent(r->{claims.add(r);r.topology().ifPresent(claims::add);});
                TopicIncarnationReports.domain(actorReport).ifPresent(claims::add);
                ScopedTopicReports.domain(actorReport).ifPresent(claims::add);
                ProtocolProbeReports.domain(actorReport).ifPresent(claims::add);
                ShareCoordinatorReports.domain(actorReport).ifPresent(claims::add);
                OverlappingInitReports.domain(actorReport).ifPresent(claims::add);
                OffsetDepartureReports.domain(actorReport).ifPresent(claims::add);
                BatchOffsetReports.domain(actorReport).ifPresent(claims::add);
                PartitionedOffsetReports.domain(actorReport).ifPresent(claims::add);
                if(claims.size()==1)return claims.get(0);
                if(!claims.isEmpty())return new studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservationBundle(claims);
            }
            return workloadReport;
        }

        /** Ends the run once, with its result (the outcome and the variant it took, if any); a second call changes nothing. */
        void finish(ScenarioResult result) {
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
            // The session is told after the monitors are released: its lane writes the run's events and must never wait for a monitor held here.
            if (bound != null) bound.lane().submit(new BindingMachine.In.RunEnded());
        }

        private boolean finishLocked(ScenarioResult result) {
            if (state == RemoteProto.RunState.RUN_STATE_TERMINAL) {
                return false;
            }
            result = HostRunOutcome.atCommit(result, cancellationRequested);
            RemoteProto.RunOutcome wire = RemoteScenarios.toWire(result.outcome());
            outcome = wire;
            finalSelection = result.selection().map(chosen -> RemoteScenarios.selectionToWire(chosen, plan)).orElse(null);
            // What the steps came to is as final as the outcome: a step still pending was never reached.
            progress.finish();
            publishStepChanges();
            finalSteps = progress.snapshot();
            finalEvidence = progress.evidence().map(RemoteScenarios::evidenceToWire).orElse(null);
            if (!launch.retainEvidence()) archive = RunEvidenceArchive.unavailable(RemoteProto.RunEvidenceStatus.RUN_EVIDENCE_STATUS_NOT_REQUESTED);
            else {
                if (archive == null) archive = RunEvidenceArchive.unavailable(finalEvidence != null
                        ? RemoteProto.RunEvidenceStatus.RUN_EVIDENCE_STATUS_CAPTURE_UNSUPPORTED
                        : (result.outcome() instanceof ScenarioOutcome.Unsupported || result.outcome() instanceof ScenarioOutcome.Inapplicable
                            ? RemoteProto.RunEvidenceStatus.RUN_EVIDENCE_STATUS_NOT_EXECUTED
                            : RemoteProto.RunEvidenceStatus.RUN_EVIDENCE_STATUS_TRACE_NOT_COMPLETED));
                archive = archive.fit(snapshotForEvidence());
                evidenceReserved -= RunEvidenceArchive.MAX_BYTES - archive.reservation();
            }
            // The report is made once, here, from the same things the run now states: it can never disagree with them or change.
            exportDocument = EvidenceExport.toJson(new ScenarioResult(result.outcome(), result.selection(), finalSteps, progress.evidence()),
                            new EvidenceExport.Provenance(plan.provenance().getDigest(), plan.provenance().getSchemaVersion(),
                                    plan.provenance().getName(), plan.provenance().getRevision(), plan.provenance().getParametersMap(),
                                    plan.provenance().getRequiredCapabilityIdsList(), executionProvenance().getBackend(),
                                    executionProvenance().hasImplementationVersion()
                                            ? Optional.of(executionProvenance().getImplementationVersion()) : Optional.empty()))
                    .getBytes(java.nio.charset.StandardCharsets.UTF_8);
            RemoteProto.RunTerminal.Builder terminal = RemoteProto.RunTerminal.newBuilder().setOutcome(wire);
            if (finalEvidence != null) {
                terminal.setEvidence(finalEvidence);
            }
            if (finalSelection != null) {
                terminal.setSelection(finalSelection);
            }
            append(RemoteProto.RunEvent.newBuilder().setTerminal(terminal));
            control.terminate();
            thread = null;
            state = RemoteProto.RunState.RUN_STATE_TERMINAL;
            notifyAll();
            return true;
        }

        /** Cancels the run if it is not over: before it starts it ends at once, while it runs its thread is interrupted. */
        void requestCancel() {
            // The session learns of the cancel before the engine's thread is interrupted, so the interrupt is read as the cancel it is.
            if (bound != null) bound.markCancelled();
            requestCancelLocked();
            if (bound != null) {
                bound.lane().submit(new BindingMachine.In.CancelRequested());
                if (isTerminal()) bound.lane().submit(new BindingMachine.In.RunEnded());
            }
        }

        private synchronized boolean isTerminal() {
            return state == RemoteProto.RunState.RUN_STATE_TERMINAL;
        }

        private void requestCancelLocked() {
            // Host lock first, then the run's monitor (see finish): a run cancelled before it started releases its slot as it
            // becomes terminal.
            synchronized (lock) {
                synchronized (this) {
                    if (state == RemoteProto.RunState.RUN_STATE_RUNNING) {
                        // Interrupted under the monitor, so it can never reach a thread that went back to the pool.
                        if (!cancellationRequested) {
                            cancellationRequested = true;
                            control.cancel();
                            thread.interrupt();
                        }
                    } else if (state == RemoteProto.RunState.RUN_STATE_CREATED) {
                        // Decided under the same monitor that starts a run, so a run is either cancelled or started, never both.
                        if (finishLocked(new ScenarioResult(new ScenarioOutcome.Cancelled("cancelled before the run started"), Optional.empty()))) {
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
