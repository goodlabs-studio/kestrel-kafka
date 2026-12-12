// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.service;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import studio.goodlabs.kafka.kestrel.application.port.out.ExternalSignals;
import studio.goodlabs.kafka.kestrel.application.port.out.WorkloadDriver;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import studio.goodlabs.kafka.kestrel.domain.cluster.BootstrapEndpoints;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProfile;

/** Run-owned external control lane shared by in-process consumers and the remote host.
 * Completion and intervention claims are not backend evidence. The runner alone grants resume.
 * The owner supplies the monitor so publication and its adapter's retained metadata are atomic.
 * Change callbacks must be nonblocking and must not acquire a different owner lock. */
public final class ExternalWorkloadControl<C> implements WorkloadDriver.Cooperative, ExternalSignals {
    public enum Refusal { INVALID, CONFLICT, CANCELLED }
    public static final class Rejected extends IllegalArgumentException {
        private static final long serialVersionUID = 1L;
        private final Refusal reason;
        Rejected(Refusal reason, String message) { super(message); this.reason = reason; }
        public Refusal reason() { return reason; }
    }
    public sealed interface Change permits EndpointsPublished, CheckpointChanged, BarrierSignalled, CompletionAccepted {}
    /** The workload was activated: its endpoints are published. Announced in the same critical section that publishes them, so a
     * snapshot taken after the announcement already holds them. */
    public record EndpointsPublished(List<String> addresses) implements Change {
        public EndpointsPublished { addresses = List.copyOf(addresses); }
    }
    public record CheckpointChanged(String name, boolean resumed) implements Change {}
    public record BarrierSignalled(String name) implements Change {}
    /** The consumer's completion claim was admitted (an identical replay is not announced again). */
    public record CompletionAccepted() implements Change {}
    public record Snapshot(List<String> addresses, List<String> checkpoints, List<String> arrived,
            List<String> resumed, List<String> barriers, boolean completed, boolean cancelled, boolean terminal) {}
    /** A bare completion is a claim only; it cannot supply typed evidence. */
    public record Done() implements WorkloadObservations {}
    private final Object monitor;
    private final ClientProfile client;
    private final Set<String> allowedBarriers;
    private final Consumer<Change> changes;
    /** The least time between activation and completion: the declared intervals of the plan, which the engine alone can measure. */
    private final long minimumWorkloadNanos;
    private WorkloadDriver.RunTime clock = WorkloadDriver.RunTime.SYSTEM;
    private long activatedAtNanos;
    private List<String> addresses = List.of(), checkpoints = List.of();
    private final List<String> arrived = new ArrayList<>(), resumed = new ArrayList<>();
    private final Set<String> barriers = new TreeSet<>();
    private boolean completed, cancelled, terminal, activated;
    private C claim;
    private WorkloadObservations observations;

    /**
     * @param minimumWorkloadMillis the least time the workload can take between its activation and its completion: the elapsed-time
     *        obligations of its plan (slice S16). A completion that arrives sooner on the run's own clock is refused: the consumer ran the
     *        workload itself and the engine cannot measure each interval, but it can bound the whole below, and a consumer cannot report
     *        time that did not pass.
     */
    public ExternalWorkloadControl(Object monitor, ClientProfile client, Set<String> allowedBarriers, long minimumWorkloadMillis, Consumer<Change> changes) {
        if (minimumWorkloadMillis < 0) throw new IllegalArgumentException("negative minimum workload time");
        this.minimumWorkloadNanos = TimeUnit.MILLISECONDS.toNanos(minimumWorkloadMillis);
        this.monitor = Objects.requireNonNull(monitor);
        this.client = Objects.requireNonNull(client);
        this.allowedBarriers = Set.copyOf(allowedBarriers);
        this.changes = Objects.requireNonNull(changes);
    }
    @Override public ClientProfile clientProfile() { return client; }
    public Snapshot snapshot() { synchronized (monitor) {
        return new Snapshot(addresses, checkpoints, List.copyOf(arrived), List.copyOf(resumed), List.copyOf(barriers), completed, cancelled, terminal);
    }}
    public Optional<WorkloadObservations> observations() { synchronized (monitor) { return Optional.ofNullable(observations); }}
    public Optional<C> claim() { synchronized (monitor) { return Optional.ofNullable(claim); }}
    public void cancel() { synchronized (monitor) { if (!terminal) { cancelled = true; monitor.notifyAll(); } }}
    public void terminate() { synchronized (monitor) { terminal = true; addresses = List.of(); monitor.notifyAll(); }}
    /** The owner interrupts the scenario runner when cancelling. Do not independently fail its workload
     * future on cancellation admission: that races the runner's Cancelled outcome with InfrastructureError. */
    private void live() throws InterruptedException {
        while (cancelled && !terminal && !Thread.currentThread().isInterrupted()) monitor.wait();
        if (terminal || Thread.currentThread().isInterrupted()) throw new InterruptedException("workload control closed");
    }
    private static Rejected invalid(String s) { return new Rejected(Refusal.INVALID, s); }
    private void admit() {
        if (terminal) throw invalid("run is terminal");
        if (cancelled) throw new Rejected(Refusal.CANCELLED, "run cancellation was already requested");
    }
    /** The first arrival advances exactly one selected checkpoint. Replayed arrivals do not advance. */
    public boolean arrive(String name) { synchronized (monitor) {
        if (arrived.contains(name)) return false;
        admit();
        if (!activated || resumed.size() >= checkpoints.size() || !checkpoints.get(resumed.size()).equals(name))
            throw invalid("checkpoint is not the next active workload checkpoint: " + name);
        arrived.add(name); changes.accept(new CheckpointChanged(name, false)); monitor.notifyAll(); return true;
    }}
    /** Barriers may be given before activation, but only if declared. */
    public boolean signalBarrier(String name) { synchronized (monitor) {
        if (!allowedBarriers.contains(name)) throw invalid("undeclared external barrier: " + name);
        if (barriers.contains(name)) return false;
        admit(); barriers.add(name); changes.accept(new BarrierSignalled(name)); monitor.notifyAll(); return true;
    }}
    /** Atomically commit a validated report and completion. Identical replays remain harmless after termination. */
    public boolean complete(C given, WorkloadObservations report) { synchronized (monitor) {
        if (completed) {
            if (!Objects.equals(claim, given)) throw new Rejected(Refusal.CONFLICT, "completion differs from retained final signal");
            return false;
        }
        admit();
        if (!activated) throw invalid("the workload has not been activated; await bootstrap publication before signalling completion");
        if (resumed.size() != checkpoints.size()) throw invalid("workload completion requires all mandatory checkpoints to resume");
        long elapsed = clock.nanoTime() - activatedAtNanos;
        if (elapsed < minimumWorkloadNanos)
            throw invalid("the workload completed " + TimeUnit.NANOSECONDS.toMillis(elapsed) + " ms after it was activated, before the "
                    + TimeUnit.NANOSECONDS.toMillis(minimumWorkloadNanos) + " ms its declared intervals take: the engine measures elapsed time, a completion cannot report it");
        claim = given; observations = report; completed = true; changes.accept(new CompletionAccepted()); monitor.notifyAll(); return true;
    }}
    @Override public boolean await(String name, Duration max) throws InterruptedException { synchronized (monitor) {
        long started = System.nanoTime(), budget = max.toNanos();
        while (!barriers.contains(name)) {
            live(); long remaining = budget - (System.nanoTime() - started);
            if (remaining <= 0) return false;
            TimeUnit.NANOSECONDS.timedWait(monitor, remaining);
        }
        live(); return true;
    }}
    @Override public WorkloadObservations run(BootstrapEndpoints endpoints, Checkpoints selected) throws InterruptedException {
        synchronized (monitor) {
            live();
            if (activated) throw new IllegalStateException("workload activated twice");
            addresses = endpoints.addresses(); checkpoints = List.copyOf(selected.names()); activated = true;
            clock = selected.time(); activatedAtNanos = clock.nanoTime();
            changes.accept(new EndpointsPublished(addresses)); monitor.notifyAll();
        }
        for (String name : checkpoints) {
            synchronized (monitor) { while (!arrived.contains(name)) { live(); monitor.wait(); } live(); }
            selected.checkpoint(name);
            synchronized (monitor) {
                live(); resumed.add(name); changes.accept(new CheckpointChanged(name, true)); monitor.notifyAll();
            }
        }
        synchronized (monitor) {
            while (!completed) { live(); monitor.wait(); }
            live(); return observations == null ? new Done() : observations;
        }
    }
    /** Wait for a state transition without polling. Terminal/cancelled states also wake the caller. */
    public Snapshot awaitChange(Snapshot previous, Duration max) throws InterruptedException, java.util.concurrent.TimeoutException {
        synchronized (monitor) {
            long started = System.nanoTime(), budget = max.toNanos();
            if (budget <= 0) throw new IllegalArgumentException("positive await bound required");
            Snapshot now;
            while ((now = snapshot()).equals(previous) && !now.terminal() && !now.cancelled()) {
                long remaining = budget - (System.nanoTime() - started);
                if (remaining <= 0) throw new java.util.concurrent.TimeoutException("workload state unchanged");
                TimeUnit.NANOSECONDS.timedWait(monitor, remaining);
            }
            return now;
        }
    }
}
