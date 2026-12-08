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

/** In-process control of a portable external workload. Native Kafka I/O remains the consumer's
 * responsibility. A checkpoint stops the control lane; it does not prove background I/O quiescent.
 * The engine owns mutation, resume permission, independent witnesses and the terminal verdict. */
public final class ExternalRun implements AutoCloseable {
    public sealed interface Completion permits Bare, Legacy, Actors {}
    public record Bare() implements Completion {}
    public record Legacy(KafkaWorkloadReport report) implements Completion { public Legacy { Objects.requireNonNull(report); } }
    public record Actors(ActorReportContract.Completion report) implements Completion { public Actors { Objects.requireNonNull(report); } }
    public record State(List<String> bootstrapServers, List<String> checkpoints, List<String> arrived,
            List<String> resumed, List<String> barriers, boolean completed, boolean cancelled, boolean terminal) {
        public State { bootstrapServers=List.copyOf(bootstrapServers); checkpoints=List.copyOf(checkpoints); arrived=List.copyOf(arrived);
            resumed=List.copyOf(resumed); barriers=List.copyOf(barriers); }
    }
    private final Object monitor;
    private final ExternalWorkloadControl<Completion> control;
    private final RunHandle<WorkloadObservations> run;
    private final PortableScenario definition;
    private final ExternalWorkloadBinding binding;
    private final Map<String,ActorBinding.Intervention> receipts = new LinkedHashMap<>();
    ExternalRun(Object monitor, ExternalWorkloadControl<Completion> control, RunHandle<WorkloadObservations> run,
            PortableScenario definition, ExternalWorkloadBinding binding) {
        this.monitor=monitor; this.control=control; this.run=run; this.definition=definition; this.binding=binding;
    }
    /** Same provenance contract as managed and unbound runs. */
    public RunProvenance provenance() { return run.provenance(); }
    public PortableScenario definition() { return definition; }
    public ExternalWorkloadBinding binding() { return binding; }
    public State state() { return state(control.snapshot()); }
    public Optional<Completion> completion() { return control.claim(); }
    public Map<String,ActorBinding.Intervention> interventionReceipts() { synchronized (monitor) { return Map.copyOf(receipts); } }
    private static State state(ExternalWorkloadControl.Snapshot s) {
        return new State(s.addresses(),s.checkpoints(),s.arrived(),s.resumed(),s.barriers(),s.completed(),s.cancelled(),s.terminal());
    }
    public State awaitChange(State previous, Duration bound) throws InterruptedException, TimeoutException {
        Objects.requireNonNull(previous);
        return state(control.awaitChange(new ExternalWorkloadControl.Snapshot(previous.bootstrapServers(),previous.checkpoints(),previous.arrived(),
                previous.resumed(),previous.barriers(),previous.completed(),previous.cancelled(),previous.terminal()),bound));
    }
    public void arrive(String checkpoint) { arrive(checkpoint, Optional.empty()); }
    public void arrive(String checkpoint, ActorBinding.Intervention receipt) { arrive(checkpoint, Optional.of(receipt)); }
    private void arrive(String checkpoint, Optional<ActorBinding.Intervention> receipt) { synchronized (monitor) {
        if (binding.actors().isPresent()) binding.actors().orElseThrow().validateReceipt(checkpoint, receipt.orElse(null));
        else if (receipt.isPresent()) throw new IllegalArgumentException("intervention receipt requires actor binding");
        if (control.arrive(checkpoint)) receipt.ifPresent(r -> receipts.put(checkpoint,r));
    }}
    public void signalBarrier(String name) { control.signalBarrier(name); }
    /** Record a complete immutable client claim. Identical replay does not change the run. */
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
                observations=legacy.report();
            }
        }
        control.complete(completion,observations);
    }
    public List<studio.goodlabs.kafka.kestrel.domain.outcome.StepResult> steps() { return run.steps(); }
    public Optional<RunHandle.Result<WorkloadObservations>> outcome() { return run.outcome(); }
    public RunHandle.Result<WorkloadObservations> await(Duration bound) throws InterruptedException, TimeoutException { return run.await(bound); }
    public void cancel() { run.cancel(); }
    @Override public void close() { run.close(); }
}
