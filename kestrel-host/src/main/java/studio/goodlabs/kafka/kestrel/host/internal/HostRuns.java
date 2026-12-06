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
import studio.goodlabs.kafka.kestrel.application.port.out.ExternalSignals;
import studio.goodlabs.kafka.kestrel.domain.outcome.StepResult;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.WorkloadDriver;
import studio.goodlabs.kafka.kestrel.bootstrap.BackendRegistry;
import studio.goodlabs.kafka.kestrel.bootstrap.KestrelBootstrap;
import studio.goodlabs.kafka.kestrel.domain.assertion.KafkaWorkloadReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import studio.goodlabs.kafka.kestrel.domain.outcome.EvidenceExport;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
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
    private final Object lock = new Object();
    private final Map<String, OperationRecord> creations = new LinkedHashMap<>();
    private final Map<String, Run> runs = new LinkedHashMap<>();
    private final ExecutorService executor;
    /** Runs that are not yet terminal. Guarded by {@link #lock}. */
    private int active;
    private long evidenceReserved;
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
                        call.onCompleted();
                        return;
                    }
                    if (!gate.awaitReady(call::isReady)) {
                        return;
                    }
                    call.onNext(event);
                    next++;
                    if (event.hasTerminal()) {
                        call.onCompleted();
                        return;
                    }
                }
            } catch (io.grpc.StatusRuntimeException lost) {
                call.onError(lost);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            } catch (RuntimeException failure) {
                call.onError(RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INFRASTRUCTURE,
                        "the run stream failed unexpectedly: " + failure.getClass().getSimpleName()));
            } finally {
                run.closeStream();
            }
        }, "kestrel-run-stream");
        streamer.setDaemon(true);
        streamer.start();
    }

    /**
     * The external workload says it is done. A claim of the caller about its own traffic, never evidence about the backend.
     * Idempotent by state; a terminal run is returned unchanged, and a run with no external workload refuses it.
     */
    RemoteProto.Run signal(String runId, String barrier, String checkpoint, RemoteProto.WorkloadReport report,
            RemoteProto.ActorCompletionReport actorReport, RemoteProto.InterventionReceipt receipt) {
        Run run = find(runId);
        if (!run.plan.externalWorkload()) {
            throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT,
                    "the run has no external workload, so there is nothing to signal");
        }
        if (checkpoint != null) {
            if (checkpoint.isEmpty() || !barrier.isEmpty() || report != null || actorReport != null) {
                throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT,
                        "checkpoint arrival requires a nonempty name and cannot accompany a barrier or report");
            }
            run.arriveCheckpoint(checkpoint, receipt);
            return run.snapshot();
        }
        if (receipt != null || (actorReport != null && !barrier.isEmpty())) {
            throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT, "actor report is final only; intervention receipt is checkpoint only");
        }
        KafkaWorkloadReport domainReport = null;
        if (report != null) {
            if (!barrier.isEmpty()) {
                throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT,
                        "a workload report accompanies the final signal, not a barrier");
            }
            if (!run.plan.readsReport()) {
                throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT,
                        "no assertion of this run reads a workload report, so it is not accepted");
            }
            domainReport = RemoteScenarios.report(report);
        }
        if (barrier.isEmpty()) {
            run.signalFinal(report, domainReport, actorReport);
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

    RemoteProto.RunEvidencePage readEvidence(RemoteProto.ReadRunEvidenceRequest request) {
        return find(request.getRunId()).readEvidence(request);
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
            WorkloadDriver driver = new WorkloadDriver.Cooperative() {
                @Override
                public studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProfile clientProfile() {
                    // The client the caller declared: a claim, which a client requirement is evaluated against and never evidence.
                    return run.plan.scenario().compatibility().client();
                }

                @Override
                public WorkloadObservations run(studio.goodlabs.kafka.kestrel.domain.cluster.BootstrapEndpoints endpoints,
                        WorkloadDriver.Checkpoints checkpoints) throws Exception {
                    run.publish(endpoints.addresses(), checkpoints.names());
                    for (String checkpoint : checkpoints.names()) {
                        run.awaitCheckpointArrival(checkpoint);
                        checkpoints.checkpoint(checkpoint);
                        run.resumeCheckpoint(checkpoint);
                    }
                    run.awaitSignal();
                    // What the caller reported, if it reported: client reported evidence, never a broker witness.
                    WorkloadObservations reported = run.workloadReport();
                    return reported != null ? reported : new ExternalWorkloadDone();
                }
            };
            ExternalSignals signals = (name, max) -> run.awaitBarrier(name, max);
            ExecuteScenario executing = run.plan.externalWorkload()
                    ? KestrelBootstrap.executeScenarioOn(registry, run.launch.target().backend(), run.launch.target().options(), driver, signals)
                    : KestrelBootstrap.executeScenarioOn(registry, run.launch.target().backend(), run.launch.target().options());
            result = executing.run(run.launch.scenario(), run.progress);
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

    /** What an external workload reports: nothing but that the caller said it finished. It is a claim, not evidence. */
    private record ExternalWorkloadDone() implements WorkloadObservations {}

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
        private List<String> endpoints = List.of();
        private RemoteProto.RunOutcome outcome;
        private boolean signalled;
        private boolean cancellationRequested;
        private List<String> checkpoints = List.of();
        private final List<String> arrivedCheckpoints = new java.util.ArrayList<>();
        private final List<String> resumedCheckpoints = new java.util.ArrayList<>();
        /** The report given with the final signal, as sent and as the domain reads it: a claim, recorded once. */
        private RemoteProto.WorkloadReport report;
        private KafkaWorkloadReport workloadReport;
        private RemoteProto.ActorCompletionReport actorReport;
        private final Map<String, RemoteProto.InterventionReceipt> interventionReceipts = new LinkedHashMap<>();
        private final java.util.TreeSet<String> barriers = new java.util.TreeSet<>();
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

        Run(String id, RemoteScenarios.Launch launch) {
            this.id = id;
            this.launch = launch;
            this.plan = launch.plan();
            progress.onChange(step -> publishStepChanges());
            if (launch.retainEvidence()) progress.onJudgedEvidence(e -> capture(e));
            append(RemoteProto.RunEvent.newBuilder()
                    .setStateChanged(RemoteProto.RunStateChanged.newBuilder().setState(RemoteProto.RunState.RUN_STATE_CREATED)));
        }

        private void capture(studio.goodlabs.kafka.kestrel.domain.assertion.Evidence evidence) {
            RunEvidenceArchive captured = RunEvidenceArchive.capture(evidence, report);
            synchronized (this) {
                if (state != RemoteProto.RunState.RUN_STATE_TERMINAL) archive = captured;
            }
        }

        private RemoteProto.Run snapshotForEvidence() {
            var builder = RemoteProto.Run.newBuilder().setRunId(id).setProvenance(plan.provenance())
                    .setExecution(launch.provenance()).setOutcome(outcome);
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
            RemoteProto.Run.Builder run = RemoteProto.Run.newBuilder().setRunId(id).setState(state).setWorkloadSignalled(signalled)
                    .setProvenance(plan.provenance()).setExecution(launch.provenance())
                    .addAllSignalledBarriers(barriers)
                    .addAllWorkloadCheckpoints(checkpoints)
                    .addAllArrivedWorkloadCheckpoints(arrivedCheckpoints)
                    .addAllResumedWorkloadCheckpoints(resumedCheckpoints)
                    .addAllSteps(RemoteScenarios.stepsToWire(state == RemoteProto.RunState.RUN_STATE_TERMINAL ? finalSteps : progress.snapshot()));
            if (launch.actorBinding() != null) run.setActorBinding(launch.actorBinding()).setBindingDigest(launch.bindingDigest())
                    .addAllInterventionReceipts(interventionReceipts.values());
            if (actorReport != null) run.setActorReport(actorReport);
            if (state == RemoteProto.RunState.RUN_STATE_RUNNING) {
                run.addAllBootstrapServers(endpoints);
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

        synchronized void publish(List<String> addresses, List<String> selectedCheckpoints) {
            if (state == RemoteProto.RunState.RUN_STATE_RUNNING && !cancellationRequested) {
                endpoints = List.copyOf(addresses);
                checkpoints = List.copyOf(selectedCheckpoints);
            }
        }

        /** Only the next selected checkpoint can arrive; acknowledged arrivals are idempotent. */
        synchronized void arriveCheckpoint(String name, RemoteProto.InterventionReceipt receipt) {
            ActorReports.receipt(launch.actorBinding(), name, receipt);
            if (arrivedCheckpoints.contains(name)) return;
            if (state != RemoteProto.RunState.RUN_STATE_RUNNING || cancellationRequested || endpoints.isEmpty()
                    || resumedCheckpoints.size() >= checkpoints.size()
                    || !checkpoints.get(resumedCheckpoints.size()).equals(name)) {
                throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT,
                        "checkpoint is not the next active workload checkpoint: " + name);
            }
            if (receipt != null) interventionReceipts.put(name, receipt);
            arrivedCheckpoints.add(name);
            append(RemoteProto.RunEvent.newBuilder().setWorkloadCheckpointChanged(
                    RemoteProto.WorkloadCheckpointChanged.newBuilder().setName(name).setResumed(false)));
        }

        synchronized void awaitCheckpointArrival(String name) throws InterruptedException {
            while (!arrivedCheckpoints.contains(name)) wait();
        }

        /** Called only after the shared Java gate issued permission. */
        synchronized void resumeCheckpoint(String name) throws InterruptedException {
            if (Thread.currentThread().isInterrupted() || state != RemoteProto.RunState.RUN_STATE_RUNNING
                    || cancellationRequested) {
                throw new InterruptedException("run cancelled before checkpoint publication");
            }
            resumedCheckpoints.add(name);
            append(RemoteProto.RunEvent.newBuilder().setWorkloadCheckpointChanged(
                    RemoteProto.WorkloadCheckpointChanged.newBuilder().setName(name).setResumed(true)));
        }

        /** Blocks until the caller signals, or the thread is interrupted (cancellation, the end of the run, the deadline). */
        synchronized void awaitSignal() throws InterruptedException {
            while (!signalled) {
                wait();
            }
        }

        /** Gives the external barrier {@code name}; given once, it stays given. */
        synchronized void signalBarrier(String name) {
            if (state != RemoteProto.RunState.RUN_STATE_TERMINAL && cancellationRequested && !barriers.contains(name)) {
                throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_CANCELLED, "run cancellation was already requested");
            }
            if (state != RemoteProto.RunState.RUN_STATE_TERMINAL && barriers.add(name)) {
                append(RemoteProto.RunEvent.newBuilder().setBarrierSignalled(RemoteProto.BarrierSignalled.newBuilder().setName(name)));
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

        /**
         * The final signal, with the workload's report if it gave one. A signal and its report are recorded together and once:
         * the same again is idempotent, a different report (or one that comes after a signal given without it) is refused.
         */
        synchronized void signalFinal(RemoteProto.WorkloadReport given, KafkaWorkloadReport domain, RemoteProto.ActorCompletionReport actors) {
            if (launch.actorBinding() != null) {
                ActorReports.report(launch.actorWorkload(), actors);
                if (given != null) throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT, "actor and legacy reports cannot be combined");
                if (signalled && !java.util.Objects.equals(actorReport, actors)) {
                    throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_ALREADY_EXISTS, "actor report differs from retained final signal");
                }
                if (state == RemoteProto.RunState.RUN_STATE_TERMINAL && !signalled) {
                    throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT, "cannot report after terminal outcome");
                }
            } else if (actors != null) {
                throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT, "actor report requires bound run");
            }
            if (state != RemoteProto.RunState.RUN_STATE_TERMINAL && cancellationRequested && !signalled) {
                throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_CANCELLED, "run cancellation was already requested");
            }
            if (state != RemoteProto.RunState.RUN_STATE_TERMINAL && endpoints.isEmpty()) {
                throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT,
                        "the workload has not been activated; await publication of its bootstrap servers before signalling completion");
            }
            if (state != RemoteProto.RunState.RUN_STATE_TERMINAL && resumedCheckpoints.size() != checkpoints.size()) {
                throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT,
                        "workload completion requires all mandatory checkpoints to resume");
            }
            if (given != null) {
                if (report != null ? !report.equals(given) : signalled) {
                    throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_ALREADY_EXISTS, report != null
                            ? "the run already recorded a different workload report; a report is recorded once"
                            : "the final signal was already given without a report; a report cannot be added after it");
                }
                if (report == null && state != RemoteProto.RunState.RUN_STATE_TERMINAL) {
                    report = given;
                    workloadReport = domain;
                }
            }
            if (actors != null && !signalled && state != RemoteProto.RunState.RUN_STATE_TERMINAL) actorReport = actors;
            signal();
        }

        synchronized WorkloadObservations workloadReport() {
            if(actorReport!=null) {
                var observations=new java.util.ArrayList<studio.goodlabs.kafka.kestrel.domain.assertion.NativeProducerIdentityReport.Observation>();
                for(var actor:actorReport.getActorsList())for(var id:actor.getNativeProducerIdentitiesList())observations.add(new studio.goodlabs.kafka.kestrel.domain.assertion.NativeProducerIdentityReport.Observation(actor.getActor(),id.getActionOrdinal(),id.getProducerId(),id.getProducerEpoch()));
                var claims=new java.util.ArrayList<WorkloadObservations>();
                if(workloadReport!=null)claims.add(workloadReport);
                if(!observations.isEmpty())claims.add(new studio.goodlabs.kafka.kestrel.domain.assertion.NativeProducerIdentityReport(observations));
                OutstandingRequestReports.domain(actorReport).ifPresent(claims::add);
                ControllerReports.domain(actorReport).ifPresent(claims::add);
                ExternalNativeReports.domain(actorReport).ifPresent(claims::add);
                CoordinatorReports.domain(actorReport).ifPresent(claims::add);
                WireAcksReports.domain(actorReport).ifPresent(claims::add);
                TransactionResolutionReports.domain(actorReport).ifPresent(claims::add);
                BatchProduceReports.domain(actorReport).ifPresent(claims::add);
                KeyedReports.domain(actorReport).ifPresent(claims::add);
                LeaderEpochReports.domain(actorReport).ifPresent(claims::add);
                TopicLifecycleReports.domain(actorReport).ifPresent(claims::add);
                TopicIncarnationReports.domain(actorReport).ifPresent(claims::add);
                ShareCoordinatorReports.domain(actorReport).ifPresent(claims::add);
                OverlappingInitReports.domain(actorReport).ifPresent(claims::add);
                OffsetDepartureReports.domain(actorReport).ifPresent(claims::add);
                BatchOffsetReports.domain(actorReport).ifPresent(claims::add);
                if(claims.size()==1)return claims.get(0);
                if(!claims.isEmpty())return new studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservationBundle(claims);
            }
            return workloadReport;
        }

        synchronized void signal() {
            if (state != RemoteProto.RunState.RUN_STATE_TERMINAL && !signalled) {
                signalled = true;
                notifyAll();
            }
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
                                    plan.provenance().getRequiredCapabilityIdsList(), launch.provenance().getBackend(),
                                    launch.provenance().hasImplementationVersion()
                                            ? Optional.of(launch.provenance().getImplementationVersion()) : Optional.empty()))
                    .getBytes(java.nio.charset.StandardCharsets.UTF_8);
            RemoteProto.RunTerminal.Builder terminal = RemoteProto.RunTerminal.newBuilder().setOutcome(wire);
            if (finalEvidence != null) {
                terminal.setEvidence(finalEvidence);
            }
            if (finalSelection != null) {
                terminal.setSelection(finalSelection);
            }
            append(RemoteProto.RunEvent.newBuilder().setTerminal(terminal));
            endpoints = List.of();
            thread = null;
            state = RemoteProto.RunState.RUN_STATE_TERMINAL;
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
                        if (!cancellationRequested) {
                            cancellationRequested = true;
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
