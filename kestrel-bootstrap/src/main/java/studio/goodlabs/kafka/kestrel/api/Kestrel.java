// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.api;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import studio.goodlabs.kafka.kestrel.application.port.in.ClusterHandle;
import studio.goodlabs.kafka.kestrel.application.port.in.ClusterOpening;
import studio.goodlabs.kafka.kestrel.application.port.out.WorkloadDriver;
import studio.goodlabs.kafka.kestrel.application.service.StepScenarioRunner;
import studio.goodlabs.kafka.kestrel.application.service.ScenarioValidation;
import studio.goodlabs.kafka.kestrel.application.service.ExternalWorkloadControl;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorReportContract;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload;
import studio.goodlabs.kafka.kestrel.domain.outcome.UnsupportedStage;
import studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario;
import studio.goodlabs.kafka.kestrel.bootstrap.BackendRegistry;
import studio.goodlabs.kafka.kestrel.bootstrap.KestrelBootstrap;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterRequest;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProfile;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioResult;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.ScenarioExtension;
import studio.goodlabs.kafka.kestrel.domain.scenario.ScenarioRequirements;

/** Consumer entry point; the registry and existing runner remain the resource and semantic authorities. */
public final class Kestrel implements AutoCloseable {
    private final BackendRegistry registry;
    private final ExecutionTarget defaultTarget;
    private final boolean ownsRegistry;
    private final Set<RunHandle<?>> runs = new LinkedHashSet<>();
    private final Set<ClusterHandle> clusters = new LinkedHashSet<>();
    private boolean closed;
    private int openingClusters;

    private Kestrel(BackendRegistry registry, boolean ownsRegistry, ExecutionTarget target) {
        this.registry = registry; this.ownsRegistry = ownsRegistry; this.defaultTarget = target;
    }
    public static Builder builder() { return new Builder(); }
    public static final class Builder {
        private BackendRegistry registry;
        private ExecutionTarget target;
        public Builder defaultTarget(ExecutionTarget value) { target = Objects.requireNonNull(value); return this; }
        /** Explicit borrowed registry: closing this facade never closes the shared registry. */
        public Builder sharedRegistry(BackendRegistry value) { registry = Objects.requireNonNull(value); return this; }
        /** Register a locally installed managed executor. Duplicate exact references are invalid.
         * Proposed contract: this skeleton does not register or discover providers. */
        public Builder actorExecutor(ActorExecutorProvider provider) {
            throw new UnsupportedOperationException("proposed managed executor registration is not implemented");
        }
        public Kestrel build() { return new Kestrel(registry == null ? BackendRegistry.discover() : registry, registry == null, target); }
    }
    public CatalogueAccess catalogue() { return new CatalogueAccess(); }
    public ScenarioAccess scenarios() { return new ScenarioAccess(); }
    public ClusterAccess clusters() { return new ClusterAccess(); }
    public Set<String> backends() { return registry.names(); }
    public static final class CatalogueAccess {
        /** Unbound metadata for every registered exact revision, sorted by id then revision; nothing is bound or allocated. */
        public List<Catalogue.Descriptor> listDescriptors() { return Catalogue.descriptors(); }
        /** Exact reference only. An unknown reference is {@link java.util.NoSuchElementException}, never a latest revision. */
        public Catalogue.Descriptor describe(Catalogue.Reference reference) { return Catalogue.describe(reference); }
        /** Bind all arguments through the same domain factory as {@link #bind} and the remote InstantiateScenario. An unknown
         * reference is {@link java.util.NoSuchElementException}; a missing, unknown or invalid argument is
         * {@link IllegalArgumentException}. The entry retains every canonical bound argument, defaults included. */
        public Catalogue.Entry instantiate(Catalogue.Reference reference, Map<String, String> arguments) {
            Objects.requireNonNull(arguments, "arguments");
            Catalogue.describe(reference);
            return Catalogue.instantiate(reference.id(), reference.revision(), arguments);
        }
        public List<Catalogue.Entry> list() { return Catalogue.list(); }
        public Catalogue.Entry get(String id, String revision) { return bind(id, revision, Map.of()); }
        public Catalogue.Entry bind(String id, String revision, Map<String, String> args) { return Catalogue.instantiate(id, revision, args); }
    }
    private ExecutionTarget target() { return Objects.requireNonNull(defaultTarget, "no default execution target configured"); }
    /** True once admission is sealed, even if cleanup still needs to finish. */
    public synchronized boolean isClosed() { return closed; }
    private void ensureOpen() { if (closed) throw new IllegalStateException("KESTREL environment is closed"); }

    public final class ClusterAccess {
        public ClusterOpening tryOpen(ClusterRequest request) { return tryOpen(request, target()); }
        public ClusterOpening tryOpen(ClusterRequest request, ExecutionTarget target) {
            synchronized (Kestrel.this) { ensureOpen(); openingClusters++; }
            try {
                var opening = KestrelBootstrap.openCluster(registry, target.backend(), target.options()).open(
                        new ClusterRequest(target.bind(request.cluster()), request.requirements(), request.compatibility()));
                if (opening instanceof ClusterOpening.Opened opened) {
                    synchronized (Kestrel.this) {
                        // Retain ownership even if the late handle's first close fails.
                        clusters.add(opened.handle());
                        if (!closed) return opening;
                    }
                    opened.handle().close();
                    synchronized (Kestrel.this) { clusters.remove(opened.handle()); }
                    return new ClusterOpening.Cancelled("environment closed during opening");
                }
                return opening;
            } finally {
                synchronized (Kestrel.this) { openingClusters--; Kestrel.this.notifyAll(); }
            }
        }
        public ClusterHandle open(ClusterRequest request) { return open(request, target()); }
        public ClusterHandle open(ClusterRequest request, ExecutionTarget target) {
            var result = tryOpen(request, target);
            return result.opened().orElseThrow(() -> new OpeningException(result));
        }
    }
    public static final class OpeningException extends RuntimeException {
        private static final long serialVersionUID = 1L;
        private final transient ClusterOpening opening;
        OpeningException(ClusterOpening opening) { super("cluster did not open: " + opening.getClass().getSimpleName()); this.opening = opening; }
        public ClusterOpening opening() { return opening; }
    }

    public final class ScenarioAccess {
        /** Pure definition admission and requirement inspection. Invalid definitions throw IllegalArgumentException;
         * this neither establishes backend support nor asserts that a workload can execute. */
        public ScenarioRequirements inspect(PortableScenario definition) { return ScenarioValidation.inspect(definition); }
        /** Add generic steps/assertions at explicit checkpoints without editing or weakening the base.
         * No target, workload implementation, provisioning or side effects; validates the complete result. */
        public PortableScenario compose(PortableScenario base, ScenarioExtension extension) {
            throw new UnsupportedOperationException("proposed additive composition is not implemented");
        }
        /** Snapshot of locally registered providers, not an assertion of per-plan support. */
        public List<ActorExecutorProvider.Descriptor> managedExecutors() {
            throw new UnsupportedOperationException("proposed managed executor discovery is not implemented");
        }
        /** Pure validation of the complete plan against an exact registered provider, using validateActors.
         * Empty means no known structural/binding refusal; it is not a verdict or backend qualification. */
        public Optional<ScenarioOutcome> validateManaged(PortableScenario definition, RunOptions options,
                ActorExecutorProvider.Reference executor) {
            throw new UnsupportedOperationException("proposed managed preflight is not implemented");
        }
        /** Execute through the registered provider on the same runner as startActors.
         * No external actor signals, implicit provider selection, fallback or second runner. */
        public RunHandle<WorkloadObservations> startManaged(PortableScenario definition, RunOptions options,
                ActorExecutorProvider.Reference executor) {
            throw new UnsupportedOperationException("proposed managed execution is not implemented");
        }
        /** Preserve exact catalogue identity and bound parameters in run provenance. */
        public RunHandle<WorkloadObservations> startManaged(Catalogue.Entry entry, RunOptions options,
                ActorExecutorProvider.Reference executor) {
            throw new UnsupportedOperationException("proposed managed catalogue execution is not implemented");
        }
        /** Preserve exact catalogue identity and bound parameters for the consumer-owned lane. */
        public ExternalRun startExternal(Catalogue.Entry entry, RunOptions options, ExternalWorkloadBinding binding) {
            throw new UnsupportedOperationException("proposed catalogue external execution is not implemented");
        }
        public Optional<ScenarioOutcome> validate(Scenario scenario) { return ScenarioValidation.validate(scenario, StepScenarioRunner.withoutWorkload()); }
        /** Pure validation of a portable experiment, not proof that a consumer can execute its actors. */
        public Optional<ScenarioOutcome> validate(PortableScenario definition) {
            return ScenarioValidation.validate(definition);
        }
        /** Validate the actual Java external binding; unsupported typed vocabularies fail before provisioning. */
        public Optional<ScenarioOutcome> validateBinding(PortableScenario definition, ExternalWorkloadBinding binding) {
            var invalid = ScenarioValidation.validate(definition);
            if (invalid.isPresent()) return invalid;
            if (!definition.externalWorkload() || definition.actorWorkload().isPresent() != binding.actors().isPresent())
                return Optional.of(new ScenarioOutcome.Invalid("external workload and actor binding must match the portable definition"));
            if (definition.actorWorkload().isPresent()) {
                var plan = definition.actorWorkload().orElseThrow();
                try { binding.actors().orElseThrow().validate(plan.interventionCheckpoints()); }
                catch (IllegalArgumentException malformed) { return Optional.of(new ScenarioOutcome.Invalid(malformed.getMessage())); }
                if (!ActorReportContract.supportsJava(plan)) return Optional.of(new ScenarioOutcome.Unsupported(Set.of(), UnsupportedStage.PREFLIGHT,
                        "Java typed receipt vocabulary does not cover this actor plan"));
            }
            var control = new ExternalWorkloadControl<ExternalRun.Completion>(new Object(), binding.client(), definition.externalBarriers(), change -> {});
            return ScenarioValidation.validate(definition.scenario(), StepScenarioRunner.withWorkload(control).withSignals(control));
        }
        public RunHandle<WorkloadObservations> start(PortableScenario definition, RunOptions options) {
            if (definition.externalWorkload()) throw new IllegalArgumentException("external portable definition requires an explicit external binding");
            return start(definition.scenario(), options);
        }
        /** The Java caller drives the declared operations through native clients, using the same control lane as remote execution. */
        public ExternalRun startExternal(PortableScenario definition, RunOptions options, ExternalWorkloadBinding binding) {
            Objects.requireNonNull(definition); Objects.requireNonNull(options); Objects.requireNonNull(binding);
            var target = options.target();
            var monitor = new Object();
            var control = new ExternalWorkloadControl<ExternalRun.Completion>(monitor, binding.client(), definition.externalBarriers(), change -> {});
            var run = new RunHandle<WorkloadObservations>(progress -> {
                var invalid = validateBinding(definition, binding);
                if (invalid.isPresent()) return new ScenarioResult(invalid.orElseThrow(), Optional.empty());
                final Scenario bound;
                try { bound = definition.bindTarget(target.bind(definition.scenario().cluster())); }
                catch (IllegalArgumentException malformed) { return new ScenarioResult(new ScenarioOutcome.Invalid(malformed.getMessage()), Optional.empty()); }
                return KestrelBootstrap.executeScenarioOn(registry, target.backend(), target.options(), control, control).run(bound, progress);
            }, () -> control.observations().orElse(null), options.evidenceRetention(), control::cancel, control::terminate);
            submit(run);
            return new ExternalRun(monitor, control, run, definition, binding);
        }
        /** Check whether a managed native executor can run this portable definition. External
         * product interventions and barriers still require the explicit external control API. */
        public Optional<ScenarioOutcome> validateActors(PortableScenario definition, RunOptions options, ActorExecutor executor) {
            Objects.requireNonNull(definition); Objects.requireNonNull(options); Objects.requireNonNull(executor);
            var invalid = ScenarioValidation.validate(definition);
            if (invalid.isPresent()) return invalid;
            if (definition.actorWorkload().isEmpty())
                return Optional.of(new ScenarioOutcome.Invalid("managed execution requires a typed actor plan"));
            var plan = definition.actorWorkload().orElseThrow();
            if (!definition.externalBarriers().isEmpty() || !plan.interventionCheckpoints().isEmpty())
                return Optional.of(new ScenarioOutcome.Unsupported(Set.of(), UnsupportedStage.PREFLIGHT,
                        "managed actor execution requires a plan without external interventions or barriers"));
            if (!ActorReportContract.supportsJava(plan))
                return Optional.of(new ScenarioOutcome.Unsupported(Set.of(), UnsupportedStage.PREFLIGHT,
                        "Java typed receipt vocabulary does not cover this actor plan"));
            var refusal = executor.unsupported(definition, options.target());
            if (refusal.isPresent()) return Optional.of(new ScenarioOutcome.Unsupported(Set.of(), UnsupportedStage.PREFLIGHT, refusal.orElseThrow()));
            final Scenario bound;
            try { bound = definition.bindTarget(options.target().bind(definition.scenario().cluster())); }
            catch (IllegalArgumentException malformed) { return Optional.of(new ScenarioOutcome.Invalid(malformed.getMessage())); }
            var targetInvalid = ScenarioValidation.validateTarget(bound);
            if (targetInvalid.isPresent()) return targetInvalid;
            return ScenarioValidation.validate(bound, StepScenarioRunner.withWorkload(actorDriver(plan, executor, new AtomicReference<>())));
        }
        /** Execute a declared actor plan with native clients on the scenario runner's owned workload
         * thread. No consumer-owned checkpoint loop or manual completion signal is required. */
        public RunHandle<WorkloadObservations> startActors(PortableScenario definition, RunOptions options, ActorExecutor executor) {
            var report = new AtomicReference<WorkloadObservations>();
            return submit(new RunHandle<>(progress -> {
                var invalid = validateActors(definition, options, executor);
                if (invalid.isPresent()) return new ScenarioResult(invalid.orElseThrow(), Optional.empty());
                var target = options.target();
                var bound = definition.bindTarget(target.bind(definition.scenario().cluster()));
                var driver = actorDriver(definition.actorWorkload().orElseThrow(), executor, report);
                return KestrelBootstrap.executeScenarioOn(registry, target.backend(), target.options(), driver).run(bound, progress);
            }, report::get, options.evidenceRetention()));
        }
        public RunHandle.Result<WorkloadObservations> runActors(PortableScenario definition, RunOptions options,
                ActorExecutor executor, Duration awaitBound) throws InterruptedException, TimeoutException {
            try (var run = startActors(definition, options, executor)) { return run.await(awaitBound); }
        }
        public <R extends WorkloadObservations> Optional<ScenarioOutcome> validateBinding(NativeDefinition<R> def, Workload<R> workload) {
            return ScenarioValidation.validate(def.scenario(), StepScenarioRunner.withWorkload(driver(def, workload, new AtomicReference<>())));
        }
        public RunHandle<WorkloadObservations> start(Scenario scenario) { return start(scenario, target()); }
        public RunHandle<WorkloadObservations> start(Scenario scenario, ExecutionTarget target) {
            return start(scenario, new RunOptions(target));
        }
        public RunHandle<WorkloadObservations> start(Scenario scenario, RunOptions options) {
            var target = options.target();
            var bound = bind(scenario, target);
            return submit(new RunHandle<>(p -> {
                var invalid = ScenarioValidation.validate(bound, StepScenarioRunner.withoutWorkload());
                if (invalid.isPresent()) return new ScenarioResult(invalid.orElseThrow(), Optional.empty());
                var targetInvalid = ScenarioValidation.validateTarget(bound);
                if (targetInvalid.isPresent()) return new ScenarioResult(targetInvalid.orElseThrow(), Optional.empty());
                return KestrelBootstrap.executeScenarioOn(registry, target.backend(), target.options()).run(bound, p);
            }, () -> null, options.evidenceRetention()));
        }
        public <R extends WorkloadObservations> RunHandle<R> start(NativeDefinition<R> definition, Workload<R> workload) { return start(definition, target(), workload); }
        public <R extends WorkloadObservations> RunHandle<R> start(NativeDefinition<R> definition, ExecutionTarget target, Workload<R> workload) {
            return start(definition, new RunOptions(target), workload);
        }
        public <R extends WorkloadObservations> RunHandle<R> start(NativeDefinition<R> definition, RunOptions options, Workload<R> workload) {
            var target = options.target();
            var report = new AtomicReference<R>();
            var bound = bind(definition.scenario(), target);
            var driver = driver(definition, workload, report);
            return submit(new RunHandle<>(p -> {
                var invalid = ScenarioValidation.validate(bound, StepScenarioRunner.withWorkload(driver));
                if (invalid.isPresent()) return new ScenarioResult(invalid.orElseThrow(), Optional.empty());
                var targetInvalid = ScenarioValidation.validateTarget(bound);
                if (targetInvalid.isPresent()) return new ScenarioResult(targetInvalid.orElseThrow(), Optional.empty());
                return KestrelBootstrap.executeScenarioOn(registry, target.backend(), target.options(), driver).run(bound, p);
            }, report::get, options.evidenceRetention()));
        }
        public ScenarioResult run(Scenario scenario, ExecutionTarget target, Duration awaitBound) throws InterruptedException, TimeoutException {
            try (var run = start(scenario, target)) { return run.await(awaitBound).scenario(); }
        }
        public <R extends WorkloadObservations> RunHandle.Result<R> run(NativeDefinition<R> def, ExecutionTarget target, Workload<R> workload, Duration awaitBound) throws InterruptedException, TimeoutException {
            try (var run = start(def, target, workload)) { return run.await(awaitBound); }
        }
        public RunHandle.Result<WorkloadObservations> run(Scenario scenario, RunOptions options, Duration awaitBound) throws InterruptedException, TimeoutException {
            try (var run = start(scenario, options)) { return run.await(awaitBound); }
        }
        public <R extends WorkloadObservations> RunHandle.Result<R> run(NativeDefinition<R> def, RunOptions options, Workload<R> workload, Duration awaitBound) throws InterruptedException, TimeoutException {
            try (var run = start(def, options, workload)) { return run.await(awaitBound); }
        }
    }
    private static WorkloadDriver.Cooperative actorDriver(ActorWorkload plan, ActorExecutor executor,
            AtomicReference<WorkloadObservations> retained) {
        return new WorkloadDriver.Cooperative() {
            @Override public ClientProfile clientProfile() { return executor.clientProfile(); }
            @Override public WorkloadObservations run(studio.goodlabs.kafka.kestrel.domain.cluster.BootstrapEndpoints endpoints,
                    Checkpoints checkpoints) throws Exception {
                if (!plan.checkpoints().equals(checkpoints.names())) throw new IllegalStateException("selected checkpoints differ from actor plan");
                final WorkloadObservations observations;
                var completed = new ArrayList<Integer>();
                try (var session = executor.open(plan, endpoints)) {
                    for (int i = 0; i < plan.actions().size(); i++) {
                        if (Thread.currentThread().isInterrupted()) throw new InterruptedException("actor execution interrupted");
                        var action = plan.actions().get(i);
                        if (action instanceof ActorWorkload.Checkpoint checkpoint) checkpoints.checkpoint(checkpoint.name());
                        else session.execute(i + 1, action);
                        completed.add(i + 1);
                    }
                    if (Thread.currentThread().isInterrupted()) throw new InterruptedException("actor execution interrupted before completion");
                    var completion = new ActorReportContract.Completion(completed, plan.actors().stream().map(ActorWorkload.Actor::id).toList(), session.reports());
                    ActorReportContract.validateJava(plan, completion);
                    observations = completion.observations().orElseGet(ExternalWorkloadControl.Done::new);
                }
                if (Thread.currentThread().isInterrupted()) throw new InterruptedException("actor execution interrupted during cleanup");
                retained.set(observations);
                return observations;
            }
        };
    }
    private static Scenario bind(Scenario scenario, ExecutionTarget target) {
        return scenario.withCluster(target.bind(scenario.cluster()));
    }
    private static <R extends WorkloadObservations> WorkloadDriver.Cooperative driver(NativeDefinition<R> def, Workload<R> workload, AtomicReference<R> report) {
        Objects.requireNonNull(workload);
        return new WorkloadDriver.Cooperative() {
            @Override public ClientProfile clientProfile() { return workload.clientProfile(); }
            @Override public R run(studio.goodlabs.kafka.kestrel.domain.cluster.BootstrapEndpoints endpoints, Checkpoints checkpoints) throws Exception {
                R result = def.reportType().cast(Objects.requireNonNull(workload.run(new Workload.Context(endpoints, checkpoints))));
                report.set(result);
                return result;
            }
        };
    }
    private synchronized <R extends WorkloadObservations> RunHandle<R> submit(RunHandle<R> run) {
        ensureOpen(); runs.removeIf(r -> r.state() == RunHandle.State.TERMINAL);
        runs.add(run);
        try { run.start(); return run; }
        catch (RuntimeException | Error failed) { runs.remove(run); throw failed; }
    }
    public static void assertPassed(ScenarioResult result) {
        if (!(result.outcome() instanceof ScenarioOutcome.Passed)) throw new AssertionError(result.outcome());
    }
    @Override public void close() {
        List<RunHandle<?>> active;
        synchronized (this) { closed = true; active = new ArrayList<>(runs); }
        active.forEach(RunHandle::cancel);
        var failures = new ArrayList<RuntimeException>();
        boolean interrupted = Thread.interrupted();
        try {
            for (var run : active) {
                try { run.close(); synchronized (this) { runs.remove(run); } }
                catch (RuntimeException e) { failures.add(e); }
                interrupted |= Thread.interrupted();
            }
            // Borrowed registry or owned, do not report completed cleanup while a facade-owned
            // opening can still publish a session. An opening that finishes late closes its own handle.
            List<ClusterHandle> handles;
            long started = System.nanoTime();
            synchronized (this) {
                while (openingClusters != 0) {
                    long remaining = RunHandle.CLOSE_BOUND.toNanos() - (System.nanoTime() - started);
                    if (remaining <= 0) {
                        failures.add(new IllegalStateException("cluster openings did not finish: " + openingClusters));
                        break;
                    }
                    try { java.util.concurrent.TimeUnit.NANOSECONDS.timedWait(this, remaining); }
                    catch (InterruptedException e) { interrupted = true; }
                }
                handles = new ArrayList<>(clusters);
            }
            for (var cluster : handles) {
                try { cluster.close(); synchronized (this) { clusters.remove(cluster); } }
                catch (RuntimeException e) { failures.add(e); }
                interrupted |= Thread.interrupted();
            }
            if (ownsRegistry) {
                try { registry.close(); }
                catch (RuntimeException e) { failures.add(e); }
            }
            if (!failures.isEmpty()) {
                var failure = new IllegalStateException("environment cleanup incomplete");
                failures.forEach(failure::addSuppressed);
                throw failure;
            }
        } finally {
            if (interrupted) Thread.currentThread().interrupt();
        }
    }
}
