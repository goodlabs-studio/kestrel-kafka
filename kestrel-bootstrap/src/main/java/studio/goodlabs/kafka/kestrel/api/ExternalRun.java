// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.api;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.TimeoutException;
import studio.goodlabs.kafka.kestrel.application.service.ExternalWorkloadControl;
import studio.goodlabs.kafka.kestrel.domain.assertion.*;
import studio.goodlabs.kafka.kestrel.domain.scenario.*;

/**
 * In-process control of a portable external workload: the consumer performs the native Kafka I/O and tells the run
 * what it has done, and the engine decides what happens next. Native Kafka I/O remains the consumer's
 * responsibility. A checkpoint stops the control lane; it does not prove background I/O quiescent.
 * The engine owns mutation, resume permission, independent witnesses and the terminal verdict.
 *
 * <p><b>Protocol.</b> Wait for the bootstrap servers with {@link #awaitEndpoints}, then connect the client to them. For each
 * of {@link #checkpoints()} in order, call {@link #arriveAndAwaitResume} when the client has reached it: only the engine grants
 * resume, after the steps between the checkpoints have finished. When all checkpoints have resumed, declare the work done with
 * {@link #complete}. Declared barriers may be signalled at any time while the run is live. Every wait is bounded, ends at once
 * when the run ends or is cancelled, and reads the run's own {@link #events()}, so a consumer writes no wait loop;
 * {@link #awaitChange} remains the low-level primitive over {@link State}.
 *
 * <p><b>Claims, not evidence.</b> Arrivals, barrier signals, intervention receipts and the completion are the
 * consumer's claims. They are admitted against the definition and binding; the verdict is judged on the
 * backend's independent record, so a claim never turns a non-pass into a pass. Replaying an identical arrival, signal or
 * completion is harmless; a completion that differs from the one already recorded is rejected.
 *
 * <p><b>Failures.</b> Misuse (an out-of-order checkpoint, an undeclared barrier, a completion before the workload is active
 * or before every checkpoint has resumed, a mismatched receipt, or a new arrival, signal or completion after the run is
 * terminal or cancelled) is
 * {@link IllegalArgumentException}. A run that is refused or fails is reported as its terminal outcome on
 * {@link #outcome()} and {@link #await}.
 *
 * <p><b>Ownership.</b> The returned run owns the execution: {@link #close()} cancels it and waits as
 * {@link RunHandle#close()} does, and {@link Kestrel#close()} closes it if the caller does not. Methods are
 * thread-safe; {@code arrive} and the receipts they record are serialised on one monitor.
 */
public final class ExternalRun implements Run<WorkloadObservations> {
    public sealed interface Completion permits Bare, Legacy, Actors {}
    public record Bare() implements Completion {}
    /**
     * What a workload without a typed actor plan reports: the records it sent ({@code report}), what it read back through the
     * system under test ({@code readback}), or both. At least one is present. A definition that declares a readback judges it,
     * so a run that completes without a matching {@code readback} is not a pass.
     */
    public record Legacy(KafkaWorkloadReport report, ReadbackReport readback) implements Completion {
        public Legacy {
            if (report == null && readback == null) throw new IllegalArgumentException("a legacy completion reports something");
        }
        public Legacy(KafkaWorkloadReport report) { this(Objects.requireNonNull(report), null); }
        public static Legacy readback(ReadbackReport readback) { return new Legacy(null, Objects.requireNonNull(readback)); }
        WorkloadObservations observations() {
            if (report == null) return readback;
            if (readback == null) return report;
            return new WorkloadObservationBundle(List.of(report, readback));
        }
    }
    public record Actors(ActorReportContract.Completion report) implements Completion { public Actors { Objects.requireNonNull(report); } }
    public record State(List<String> bootstrapServers, List<String> checkpoints, List<String> arrived,
            List<String> resumed, List<String> barriers, boolean completed, boolean cancelled, boolean terminal) {
        public State { bootstrapServers=List.copyOf(bootstrapServers); checkpoints=List.copyOf(checkpoints); arrived=List.copyOf(arrived);
            resumed=List.copyOf(resumed); barriers=List.copyOf(barriers); }
    }
    private final Object monitor;
    private final ExternalWorkloadControl<Completion> control;
    private final RunHandle<WorkloadObservations> run;
    private final RunEventLog log;
    private final PortableScenario definition;
    private final ExternalWorkloadBinding binding;
    private final Map<String,ActorBinding.Intervention> receipts = new LinkedHashMap<>();
    ExternalRun(Object monitor, ExternalWorkloadControl<Completion> control, RunHandle<WorkloadObservations> run, RunEventLog log,
            PortableScenario definition, ExternalWorkloadBinding binding) {
        this.monitor=monitor; this.control=control; this.run=run; this.log=log; this.definition=definition; this.binding=binding;
    }
    /** Same provenance contract as managed and unbound runs. */
    @Override public RunProvenance provenance() { return run.provenance(); }
    /** The portable definition this run was started from. */
    public PortableScenario definition() { return definition; }
    /** The client declaration and intervention choices this run was started with. */
    public ExternalWorkloadBinding binding() { return binding; }
    /** An immutable snapshot of the control lane. The bootstrap servers are empty until the workload is active, and empty
     * again once the run is terminal. */
    public State state() { return state(control.snapshot()); }
    /** The run's lifecycle, as on every handle; {@link #state()} is the control lane's view and keeps its name. */
    @Override public RunHandle.State lifecycle() { return run.state(); }
    /** The completion claim the consumer recorded, if any. A claim only; not backend evidence. */
    public Optional<Completion> completion() { return control.claim(); }
    /** The intervention receipts accepted so far, by checkpoint. They are consumer claims. */
    public Map<String,ActorBinding.Intervention> interventionReceipts() { synchronized (monitor) { return Map.copyOf(receipts); } }
    private static State state(ExternalWorkloadControl.Snapshot s) {
        return new State(s.addresses(),s.checkpoints(),s.arrived(),s.resumed(),s.barriers(),s.completed(),s.cancelled(),s.terminal());
    }
    /**
     * Blocks until the control lane differs from {@code previous}, then returns the new state. Returns at once if the run
     * is already cancelled or terminal, whether or not the state changed, so a loop on it ends.
     *
     * @throws IllegalArgumentException if {@code bound} is zero or negative
     * @throws TimeoutException if nothing changed within {@code bound}; the run is not affected
     */
    public State awaitChange(State previous, Duration bound) throws InterruptedException, TimeoutException {
        Objects.requireNonNull(previous);
        return state(control.awaitChange(new ExternalWorkloadControl.Snapshot(previous.bootstrapServers(),previous.checkpoints(),previous.arrived(),
                previous.resumed(),previous.barriers(),previous.completed(),previous.cancelled(),previous.terminal()),bound));
    }
    /** Reports that the client has reached {@code checkpoint}. Only the next selected checkpoint is admitted; the engine
     * then runs the intervening steps and grants resume, visible as {@link State#resumed()}. Repeating an arrival that was
     * already admitted does nothing. With a typed actor binding, a checkpoint that has a bound intervention needs the
     * receipt overload, and one without must not supply a receipt.
     *
     * @throws IllegalArgumentException if the checkpoint is not the next active one, the workload is not yet active, the
     *         run is terminal or cancelled, or the receipt does not match the binding */
    public void arrive(String checkpoint) { arrive(checkpoint, Optional.empty()); }
    /** Like {@link #arrive(String)}, recording the product intervention the consumer performed at the checkpoint. The
     * receipt must equal the binding's explicit choice for that checkpoint; it is a claim, not proof of the
     * product's effect, and is retained in {@link #interventionReceipts()}. Rejected if the binding has no actors. */
    public void arrive(String checkpoint, ActorBinding.Intervention receipt) { arrive(checkpoint, Optional.of(receipt)); }
    private void arrive(String checkpoint, Optional<ActorBinding.Intervention> receipt) { synchronized (monitor) {
        if (binding.actors().isPresent()) binding.actors().orElseThrow().validateReceipt(checkpoint, receipt.orElse(null));
        else if (receipt.isPresent()) throw new IllegalArgumentException("intervention receipt requires actor binding");
        if (control.arrive(checkpoint)) receipt.ifPresent(r -> { receipts.put(checkpoint,r); log.interventionRecorded(checkpoint); });
    }}
    /**
     * The bootstrap servers the workload connects to, as soon as the run has published them: the one wait before the workload
     * can start. Returns at once if they were published already, and keeps returning them after the run ends.
     *
     * @throws IllegalArgumentException if {@code bound} is zero or negative
     * @throws TimeoutException if they were not published within {@code bound}; the run is not affected, and the wait may be repeated
     * @throws RunEndedException if the run ended, or cancellation was requested, before it published them (a refused definition or
     *         binding never does); {@link RunEndedException#result()} carries the result
     */
    public List<String> awaitEndpoints(Duration bound) throws InterruptedException, TimeoutException {
        var awaited = awaitCondition(new RunCondition.EndpointsPublished(), bound);
        switch (awaited.kind()) {
            case SATISFIED: return log.endpoints().orElseThrow();
            case TIMED_OUT: throw new TimeoutException("the run has not published its bootstrap servers");
            default: throw new RunEndedException("it published its bootstrap servers", awaited);
        }
    }
    /** Like {@link #arriveAndAwaitResume(String, Optional, Duration)} for a checkpoint with no bound intervention. */
    public void arriveAndAwaitResume(String checkpoint, Duration bound) throws InterruptedException, TimeoutException {
        arriveAndAwaitResume(checkpoint, Optional.empty(), bound);
    }
    /** Like {@link #arriveAndAwaitResume(String, Optional, Duration)}, recording the intervention the consumer performed at the checkpoint. */
    public void arriveAndAwaitResume(String checkpoint, ActorBinding.Intervention receipt, Duration bound) throws InterruptedException, TimeoutException {
        arriveAndAwaitResume(checkpoint, Optional.of(Objects.requireNonNull(receipt, "receipt")), bound);
    }
    /**
     * Reports that the client has reached {@code checkpoint} (as {@link #arrive(String)}, with the receipt as that overload takes
     * it) and waits until the engine grants resume, which it does after the steps between the checkpoints have finished. It is
     * the whole of the per-checkpoint duty of a consumer. Repeating it for an admitted checkpoint repeats only the wait, so a
     * call that timed out can simply be made again; the checkpoint is never arrived at twice.
     *
     * @throws IllegalArgumentException if the arrival is refused as {@link #arrive} refuses it (not the next checkpoint, the workload
     *         not yet active, a receipt that does not match the binding), or if {@code bound} is zero or negative
     * @throws TimeoutException if resume was not granted within {@code bound}; the arrival stands and the run is not affected
     * @throws RunEndedException if the run ended, or cancellation was requested, before resume was granted
     */
    public void arriveAndAwaitResume(String checkpoint, Optional<ActorBinding.Intervention> receipt, Duration bound) throws InterruptedException, TimeoutException {
        Objects.requireNonNull(checkpoint, "checkpoint");
        if (bound.isNegative() || bound.isZero()) throw new IllegalArgumentException("positive await bound required");
        var resumed = new RunCondition.CheckpointResumed(checkpoint);
        try { arrive(checkpoint, receipt); }
        catch (IllegalArgumentException refused) {
            // A run that is over refuses every arrival; say so as the wait would, instead of as a misuse of the lane.
            var over = awaitCondition(resumed, Duration.ofNanos(1));
            if (over.kind() == AwaitResult.Kind.TERMINAL_FIRST || over.kind() == AwaitResult.Kind.CANCELLED) throw new RunEndedException("it resumed " + checkpoint, over);
            throw refused;
        }
        var awaited = awaitCondition(resumed, bound);
        switch (awaited.kind()) {
            case SATISFIED: return;
            case TIMED_OUT: throw new TimeoutException("resume of " + checkpoint + " was not granted");
            default: throw new RunEndedException("it resumed " + checkpoint, awaited);
        }
    }
    /** The checkpoints the definition selects, in the order the workload must arrive at them. */
    public List<String> checkpoints() { return Steps.workloadCheckpoints(definition.scenario().steps()); }
    /** Signals an external barrier the definition declares, which may be done before the workload is active. Repeating a
     * signal does nothing. An undeclared barrier, or a signal after the run is terminal or cancelled, is
     * {@link IllegalArgumentException}. */
    public void signalBarrier(String name) { control.signalBarrier(name); }
    /**
     * Records the consumer's complete, immutable completion claim, once the workload is active and every checkpoint has
     * resumed. With a typed actor plan it must be {@link Actors} and is validated against the plan; without one it may be
     * {@link Bare}, or {@link Legacy} only if a portable assertion reads the workload report. An identical replay does not
     * change the run, also after termination. The claim is admitted, not trusted: the verdict still rests on the backend's
     * evidence.
     *
     * @throws IllegalArgumentException if the completion does not match the definition, is premature, differs from one
     *         already recorded, or the run is cancelled or terminal
     */
    public void complete(Completion completion) {
        Objects.requireNonNull(completion);
        WorkloadObservations observations = null;
        if (definition.actorWorkload().isPresent()) {
            if (!(completion instanceof Actors actors)) throw new IllegalArgumentException("typed actor completion required");
            ActorReportContract.validateJava(definition.actorWorkload().orElseThrow(), actors.report());
            observations=actors.report().observations().orElse(null);
        } else {
            if (completion instanceof Actors) throw new IllegalArgumentException("actor report requires bound actor plan");
            if (completion instanceof Legacy legacy) {
                if (definition.scenario().assertions().stream().noneMatch(a -> a instanceof EvidenceAssertion e && e.requiresWorkload()))
                    throw new IllegalArgumentException("no portable assertion reads the workload report");
                observations=legacy.observations();
            }
        }
        control.complete(completion,observations);
    }
    /** What became of each step so far; see {@link RunHandle#steps()}. */
    @Override public List<studio.goodlabs.kafka.kestrel.domain.outcome.StepResult> steps() { return run.steps(); }
    /** The terminal result, or empty while the run executes; see {@link RunHandle#outcome()}. */
    @Override public Optional<RunHandle.Result<WorkloadObservations>> outcome() { return run.outcome(); }
    /** Blocks for the terminal result; the timeout is not cancellation. See {@link RunHandle#await}. */
    @Override public RunHandle.Result<WorkloadObservations> await(Duration bound) throws InterruptedException, TimeoutException { return run.await(bound); }
    /** Waits for a fact the run recorded, the end of the run, a cancellation request or the bound; see {@link Run#awaitCondition}. */
    @Override public AwaitResult awaitCondition(RunCondition condition, Duration bound) throws InterruptedException { return run.awaitCondition(condition, bound); }
    /** The cursor over this run's events, control-lane transitions included; see {@link RunEvents}. */
    @Override public RunEvents events() { return run.events(); }
    /** Requests cancellation without waiting; see {@link RunHandle#cancel()}. Later control calls are rejected. */
    @Override public void cancel() { run.cancel(); }
    /** Cancels the run and waits, bounded, for its cleanup; see {@link RunHandle#close()}. */
    @Override public void close() { run.close(); }
}
