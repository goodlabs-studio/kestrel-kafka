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
import studio.goodlabs.kafka.kestrel.definition.DefinitionDigest;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterRequest;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProfile;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioResult;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.ScenarioExtension;
import studio.goodlabs.kafka.kestrel.domain.scenario.ScenarioRequirements;

/**
 * Consumer entry point: one facade owning the runs and cluster handles it starts, over a backend registry.
 * It adds no scenario semantics of its own; every run goes through the same runner, admission and outcome taxonomy
 * as remote execution.
 *
 * <p><b>Three ways to use it.</b> {@link #clusters()} opens a cluster for a test that orchestrates its own system
 * under test; {@link #scenarios()} runs a scenario on the runner, with a native {@link Workload}, a managed
 * {@link ActorExecutor} or a consumer-driven {@link ExternalRun}; {@link #catalogue()} discovers and binds the built-in
 * recipes. Which backend a run uses is an execution choice carried by an {@link ExecutionTarget}, never part of the
 * definition. A method without a target or {@link RunOptions} uses the builder's default target and throws
 * {@link NullPointerException} if none was configured.
 *
 * <p><b>Outcomes, not exceptions.</b> A scenario that cannot run, or does not hold, is reported as a
 * {@link ScenarioOutcome} on the run's result. Only {@link ScenarioOutcome.Passed} is a pass; {@code Unsupported},
 * {@code Inapplicable}, {@code Invalid}, {@code Cancelled} and {@code InfrastructureError} are never passes, however
 * a caller's suite policy treats them. Exceptions signal misuse of this API (a closed facade, a null or malformed
 * argument, an external definition started without a binding).
 *
 * <p><b>Ownership and cleanup.</b> The facade owns every {@link RunHandle}, {@link ExternalRun} and
 * {@link ClusterHandle} it hands out and closes whatever is still open in {@link #close()}. It owns its backend
 * registry, and therefore the backend processes that registry launched, unless the registry was supplied through
 * {@link Builder#sharedRegistry}. Closing a run or handle yourself is always allowed and does not stop the registry.
 *
 * <p><b>Thread safety.</b> The facade can be used from several threads; admission, accessors and {@link #close()}
 * synchronise on it. Each started run executes on its own daemon thread, so runs are not serialised by the facade.
 */
public final class Kestrel implements AutoCloseable {
    private final BackendRegistry registry;
    private final ExecutionTarget defaultTarget;
    private final boolean ownsRegistry;
    private final ManagedExecutorRegistry managed;
    private final Set<RunHandle<?>> runs = new LinkedHashSet<>();
    private final Set<ClusterHandle> clusters = new LinkedHashSet<>();
    private boolean closed;
    private int openingClusters;

    private Kestrel(BackendRegistry registry, boolean ownsRegistry, ExecutionTarget target, ManagedExecutorRegistry managed) {
        this.registry = registry; this.ownsRegistry = ownsRegistry; this.defaultTarget = target; this.managed = managed;
    }
    /** A new builder. Nothing is discovered or started until {@link Builder#build()}. */
    public static Builder builder() { return new Builder(); }
    /** Not thread-safe; configure it on one thread. */
    public static final class Builder {
        private BackendRegistry registry;
        private ExecutionTarget target;
        private final List<ActorExecutorProvider> providers = new ArrayList<>();
        /** The target used by the methods that take none. Optional: without it those methods throw
         * {@link NullPointerException}; the overloads that take a target or {@link RunOptions} do not need it. */
        public Builder defaultTarget(ExecutionTarget value) { target = Objects.requireNonNull(value); return this; }
        /** Explicit borrowed registry: closing this facade never closes the shared registry, which stays with its
         * owner. Without this call {@link #build()} discovers a registry that the facade owns and closes. */
        public Builder sharedRegistry(BackendRegistry value) { registry = Objects.requireNonNull(value); return this; }
        /** Register a locally installed managed executor. A duplicate exact reference is invalid. Nothing is selected,
         * discovered or loaded implicitly: an unregistered executor does not exist for this facade. */
        public Builder actorExecutor(ActorExecutorProvider provider) {
            Objects.requireNonNull(provider, "provider");
            var reference = Objects.requireNonNull(provider.descriptor(), "provider descriptor").reference();
            if (providers.stream().anyMatch(p -> p.descriptor().reference().equals(reference)))
                throw new IllegalArgumentException("duplicate managed executor " + reference.id() + "@" + reference.revision());
            providers.add(provider);
            return this;
        }
        /** Builds the facade. Without {@link #sharedRegistry} it discovers the backends on the classpath, which the
         * facade then owns. */
        public Kestrel build() {
            return new Kestrel(registry == null ? BackendRegistry.discover() : registry, registry == null, target,
                    ManagedExecutorRegistry.of(providers));
        }
    }
    /** Discovery and binding of the built-in recipes. Static, pure and independent of whether the facade is open. */
    public CatalogueAccess catalogue() { return new CatalogueAccess(); }
    /** Admission, validation and execution of scenarios. Starting a run requires the facade to be open. */
    public ScenarioAccess scenarios() { return new ScenarioAccess(); }
    /** Opening clusters for tests that orchestrate their own system under test. Requires the facade to be open. */
    public ClusterAccess clusters() { return new ClusterAccess(); }
    /** Names of the backends the registry can start, sorted. A name here says a provider is registered, not that a
     * given scenario is supported on it: support is negotiated per run. */
    public Set<String> backends() { return registry.names(); }
    public static final class CatalogueAccess {
        /** Unbound metadata for every registered exact revision, sorted by id then revision; nothing is bound or allocated.
         * The descriptor declares the recipe and its parameters, not whether any backend or client can run it. */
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
        /** Every registered revision bound with its default arguments, as complete executable instances. */
        public List<Catalogue.Entry> list() { return Catalogue.list(); }
        /** The exact revision bound with no arguments, so every parameter takes its default. An unknown id or revision, or a
         * parameter with no default, is {@link IllegalArgumentException}. */
        public Catalogue.Entry get(String id, String revision) { return bind(id, revision, Map.of()); }
        /** Binds the arguments to the exact revision and validates them before any topology, step or assertion is built.
         * An unknown id or revision, or a missing, unknown or invalid argument, is {@link IllegalArgumentException}; note
         * that, unlike {@link #instantiate}, an unknown reference is not {@link java.util.NoSuchElementException}. Nothing
         * is provisioned. */
        public Catalogue.Entry bind(String id, String revision, Map<String, String> args) { return Catalogue.instantiate(id, revision, args); }
    }
    private ExecutionTarget target() { return Objects.requireNonNull(defaultTarget, "no default execution target configured"); }
    /** True once {@link #close()} has begun: no further run or cluster is admitted, even if cleanup has not finished. */
    public synchronized boolean isClosed() { return closed; }
    private void ensureOpen() { if (closed) throw new IllegalStateException("KESTREL environment is closed"); }

    /**
     * Opens a cluster handle for a test that runs its own system under test and assertions. Opening negotiates
     * compatibility and capabilities exactly as scenario execution does (preflight, then the started session), and the
     * handle runs no steps and judges nothing.
     */
    public final class ClusterAccess {
        /** {@link #tryOpen(ClusterRequest, ExecutionTarget)} on the default target. */
        public ClusterOpening tryOpen(ClusterRequest request) { return tryOpen(request, target()); }
        /**
         * Opens a cluster and reports why it could not, as a value: {@link ClusterOpening.Opened} carries the handle;
         * {@link ClusterOpening.Unsupported}, {@link ClusterOpening.Inapplicable}, {@link ClusterOpening.Cancelled} and
         * {@link ClusterOpening.InfrastructureError} carry the refusal. None of them is an opened cluster.
         *
         * <p>The target's endpoints and security, when present, replace those of the request's cluster specification.
         * The opened handle is owned by the caller and also tracked by this facade, which closes it in {@link #close()} if
         * it is still open. If the facade is closed while the opening is in progress, the handle that results is closed and
         * the result is {@code Cancelled}. Opening blocks until the backend has answered.
         *
         * @throws IllegalStateException if the facade is closed
         */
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
        /** {@link #open(ClusterRequest, ExecutionTarget)} on the default target. */
        public ClusterHandle open(ClusterRequest request) { return open(request, target()); }
        /** Like {@link #tryOpen(ClusterRequest, ExecutionTarget)} but returns the handle, or throws {@link OpeningException}
         * carrying the refusal. Close the handle when the test is done; the facade also closes it on {@link #close()}. */
        public ClusterHandle open(ClusterRequest request, ExecutionTarget target) {
            var result = tryOpen(request, target);
            return result.opened().orElseThrow(() -> new OpeningException(result));
        }
    }
    /** Thrown by {@link ClusterAccess#open} when the cluster did not open. {@link #opening()} says why; it is never an
     * opened cluster. */
    public static final class OpeningException extends RuntimeException {
        private static final long serialVersionUID = 1L;
        private final transient ClusterOpening opening;
        OpeningException(ClusterOpening opening) { super("cluster did not open: " + opening.getClass().getSimpleName()); this.opening = opening; }
        /** The refusal: unsupported, inapplicable, cancelled or an infrastructure error. */
        public ClusterOpening opening() { return opening; }
    }

    /**
     * Validates and executes scenarios. Every {@code start} method returns at once with a {@link RunHandle} (or
     * {@link ExternalRun}) that owns the execution on a thread of its own; its {@link RunHandle#await await} is bounded and
     * is not cancellation. The {@code run} methods are the blocking conveniences: they start, await and close.
     *
     * <p>Admission is shared by all modes. A definition that is invalid, a target that cannot honour it, a capability the
     * backend lacks or a Kafka target the scenario does not apply to ends the run with a terminal
     * {@code Invalid}, {@code Unsupported}, {@code Inapplicable} or {@code InfrastructureError} outcome rather than an
     * exception, before any cluster is provisioned where that is decidable. The {@code validate} methods are the pure
     * subset: they provision nothing and an empty result means no known refusal, not a verdict or a qualification.
     *
     * <p>All {@code start} methods throw {@link IllegalStateException} once the facade is closed.
     */
    public final class ScenarioAccess {
        /** Pure definition admission and requirement inspection. Invalid definitions throw {@link IllegalArgumentException};
         * this neither establishes backend support nor asserts that a workload can execute. */
        public ScenarioRequirements inspect(PortableScenario definition) { return ScenarioValidation.inspect(definition); }
        /** Add generic steps/assertions at explicit checkpoints without editing or weakening the base.
         * No target, workload implementation, provisioning or side effects; validates the complete result. */
        public PortableScenario compose(PortableScenario base, ScenarioExtension extension) {
            return ScenarioValidation.compose(base, extension);
        }
        /** Snapshot of locally registered providers sorted by reference: not an assertion of per-plan support. */
        public List<ActorExecutorProvider.Descriptor> managedExecutors() { return managed.descriptors(); }
        /** Pure validation of the complete plan against an exact registered provider, using the shared managed admission.
         * Empty means no known structural or binding refusal; it is not a verdict or backend qualification. An unknown
         * provider is {@link java.util.NoSuchElementException}. No client or backend session is opened. */
        public Optional<ScenarioOutcome> validateManaged(PortableScenario definition, RunOptions options,
                ActorExecutorProvider.Reference executor) {
            Objects.requireNonNull(definition); Objects.requireNonNull(options);
            return ManagedActorExecution.validate(definition, options, managed.create(executor));
        }
        /** Execute through the registered provider on the same runner as startActors. A plan the provider cannot execute is a
         * terminal Unsupported run created without provisioning. No external actor signals, implicit provider selection,
         * fallback or second runner; an unknown provider is {@link java.util.NoSuchElementException} before any run exists. */
        public RunHandle<WorkloadObservations> startManaged(PortableScenario definition, RunOptions options,
                ActorExecutorProvider.Reference executor) {
            return startManaged(definition, options, executor, provenanceOf(definition, options, Optional.empty(), Map.of(),
                    Optional.of(managed.descriptor(executor))));
        }
        /** Preserve exact catalogue identity and bound parameters in run provenance. The entry is first checked against the
         * catalogue's own registration of that exact revision. */
        public RunHandle<WorkloadObservations> startManaged(Catalogue.Entry entry, RunOptions options,
                ActorExecutorProvider.Reference executor) {
            Catalogue.verify(entry);
            return startManaged(entry.definition(), options, executor, provenanceOf(entry, options, Optional.of(managed.descriptor(executor))));
        }
        private RunHandle<WorkloadObservations> startManaged(PortableScenario definition, RunOptions options,
                ActorExecutorProvider.Reference reference, RunProvenance provenance) {
            Objects.requireNonNull(definition); Objects.requireNonNull(options);
            var executor = managed.create(reference);
            return startActors(definition, options, executor, provenance);
        }
        /** Preserve exact catalogue identity and bound parameters for the consumer-owned lane. */
        public ExternalRun startExternal(Catalogue.Entry entry, RunOptions options, ExternalWorkloadBinding binding) {
            Catalogue.verify(entry);
            return startExternal(entry.definition(), options, binding, provenanceOf(entry, options, Optional.empty()));
        }
        /** Pure validation of every variant of a scenario against the runner's definition rules, with no workload.
         * An empty result means no refusal was found; a present outcome is the terminal outcome the run would have. */
        public Optional<ScenarioOutcome> validate(Scenario scenario) { return ScenarioValidation.validate(scenario, StepScenarioRunner.withoutWorkload()); }
        /** Pure validation of a portable experiment, not proof that a consumer can execute its actors. */
        public Optional<ScenarioOutcome> validate(PortableScenario definition) {
            return ScenarioValidation.validate(definition);
        }
        /** Pure validation of the actual Java external binding against the definition: the binding must match whether the
         * definition declares an actor plan, its intervention choices must be well formed, and the Java receipt vocabulary
         * must cover the plan (otherwise {@code Unsupported} at {@code PREFLIGHT}). It opens no client and no backend. */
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
        /** Runs a portable definition that declares no external workload. A definition that does, with or without an actor
         * plan, needs a workload binding and throws {@link IllegalArgumentException} here: use
         * {@link #startExternal(PortableScenario, RunOptions, ExternalWorkloadBinding)} or a managed executor. */
        public RunHandle<WorkloadObservations> start(PortableScenario definition, RunOptions options) {
            if (definition.externalWorkload()) throw new IllegalArgumentException("external portable definition requires an explicit external binding");
            return start(definition.scenario(), options);
        }
        /**
         * The Java caller drives the declared operations through native clients, using the same control lane as remote
         * execution. Returns once the run is submitted; the run then waits for the caller's checkpoint arrivals, barrier
         * signals and completion through the returned {@link ExternalRun}, which owns the run. The caller's client I/O is its
         * own responsibility and is not evidence; the engine owns mutation, resume permission and the verdict. A binding that
         * does not match the definition, or a malformed target binding, is a terminal {@code Invalid} on the run, not an
         * exception.
         */
        public ExternalRun startExternal(PortableScenario definition, RunOptions options, ExternalWorkloadBinding binding) {
            Objects.requireNonNull(definition); Objects.requireNonNull(options);
            return startExternal(definition, options, binding, provenanceOf(definition, options, Optional.empty(), Map.of(), Optional.empty()));
        }
        private ExternalRun startExternal(PortableScenario definition, RunOptions options, ExternalWorkloadBinding binding,
                RunProvenance provenance) {
            Objects.requireNonNull(definition); Objects.requireNonNull(options); Objects.requireNonNull(binding);
            var target = options.target();
            var monitor = new Object();
            var control = new ExternalWorkloadControl<ExternalRun.Completion>(monitor, binding.client(), definition.externalBarriers(), change -> {});
            var version = new BackendVersionObserver();
            var run = new RunHandle<WorkloadObservations>(provenance, version, progress -> {
                var invalid = validateBinding(definition, binding);
                if (invalid.isPresent()) return new ScenarioResult(invalid.orElseThrow(), Optional.empty());
                final Scenario bound;
                try { bound = definition.bindTarget(target.bind(definition.scenario().cluster())); }
                catch (IllegalArgumentException malformed) { return new ScenarioResult(new ScenarioOutcome.Invalid(malformed.getMessage()), Optional.empty()); }
                return KestrelBootstrap.executeScenarioOn(registry, target.backend(), target.options(), control, control, version).run(bound, progress);
            }, () -> control.observations().orElse(null), options.evidenceRetention(), control::cancel, control::terminate);
            submit(run);
            return new ExternalRun(monitor, control, run, definition, binding);
        }
        /** Pure admission of a portable definition for a managed executor on the options' target, with no client or backend
         * opened. A definition without a typed actor plan, or a malformed target binding, is {@code Invalid}; a plan the
         * executor or the Java receipt vocabulary cannot execute, or one that needs an external intervention or barrier, is
         * {@code Unsupported} at {@code PREFLIGHT}. Empty means no known refusal. External interventions and barriers
         * require the explicit external control API. */
        public Optional<ScenarioOutcome> validateActors(PortableScenario definition, RunOptions options, ActorExecutor executor) {
            return ManagedActorExecution.validate(definition, options, executor);
        }
        /** Execute a declared actor plan with native clients on the scenario runner's owned workload
         * thread. No consumer-owned checkpoint loop or manual completion signal is required. */
        public RunHandle<WorkloadObservations> startActors(PortableScenario definition, RunOptions options, ActorExecutor executor) {
            return startActors(definition, options, executor, provenanceOf(definition, options, Optional.empty(), Map.of(), Optional.empty()));
        }
        private RunHandle<WorkloadObservations> startActors(PortableScenario definition, RunOptions options, ActorExecutor executor,
                RunProvenance provenance) {
            var report = new AtomicReference<WorkloadObservations>();
            var version = new BackendVersionObserver();
            return submit(new RunHandle<>(provenance, version, progress -> {
                var invalid = validateActors(definition, options, executor);
                if (invalid.isPresent()) return new ScenarioResult(invalid.orElseThrow(), Optional.empty());
                var target = options.target();
                var bound = definition.bindTarget(target.bind(definition.scenario().cluster()));
                var driver = ManagedActorExecution.driver(definition.actorWorkload().orElseThrow(), executor,
                        completion -> report.set(completion.observations().orElseGet(ExternalWorkloadControl.Done::new)));
                return KestrelBootstrap.executeScenarioOn(registry, target.backend(), target.options(), driver, version).run(bound, progress);
            }, report::get, options.evidenceRetention()));
        }
        /** Starts the plan, awaits it for at most {@code awaitBound} and closes the run. If the await times out, the run is
         * cancelled and closed before the {@link TimeoutException} propagates. */
        public RunHandle.Result<WorkloadObservations> runActors(PortableScenario definition, RunOptions options,
                ActorExecutor executor, Duration awaitBound) throws InterruptedException, TimeoutException {
            try (var run = startActors(definition, options, executor)) { return run.await(awaitBound); }
        }
        /** Pure validation of a native definition together with its workload's declared client profile. It does not invoke
         * the workload. */
        public <R extends WorkloadObservations> Optional<ScenarioOutcome> validateBinding(NativeDefinition<R> def, Workload<R> workload) {
            return ScenarioValidation.validate(def.scenario(), StepScenarioRunner.withWorkload(driver(def, workload, new AtomicReference<>())));
        }
        /** Runs a workload-free scenario on the default target. */
        public RunHandle<WorkloadObservations> start(Scenario scenario) { return start(scenario, target()); }
        public RunHandle<WorkloadObservations> start(Scenario scenario, ExecutionTarget target) {
            return start(scenario, new RunOptions(target));
        }
        /** Runs a scenario with no workload. The returned handle's report is always empty. Target-dependent preconditions
         * are checked on the run's thread, so a refusal is the terminal outcome, not an exception. */
        public RunHandle<WorkloadObservations> start(Scenario scenario, RunOptions options) {
            var target = options.target();
            var bound = bind(scenario, target);
            var version = new BackendVersionObserver();
            return submit(new RunHandle<>(provenanceOf(scenario, target), version, p -> {
                var invalid = ScenarioValidation.validate(bound, StepScenarioRunner.withoutWorkload());
                if (invalid.isPresent()) return new ScenarioResult(invalid.orElseThrow(), Optional.empty());
                var targetInvalid = ScenarioValidation.validateTarget(bound);
                if (targetInvalid.isPresent()) return new ScenarioResult(targetInvalid.orElseThrow(), Optional.empty());
                return KestrelBootstrap.executeScenarioOn(registry, target.backend(), target.options(), version).run(bound, p);
            }, () -> null, options.evidenceRetention()));
        }
        /** {@link #start(NativeDefinition, RunOptions, Workload)} on the default target. */
        public <R extends WorkloadObservations> RunHandle<R> start(NativeDefinition<R> definition, Workload<R> workload) { return start(definition, target(), workload); }
        public <R extends WorkloadObservations> RunHandle<R> start(NativeDefinition<R> definition, ExecutionTarget target, Workload<R> workload) {
            return start(definition, new RunOptions(target), workload);
        }
        /**
         * Runs a scenario whose workload is the caller's {@link Workload}. The runner invokes the workload once, on a thread
         * it owns, when the scenario's {@code StartWorkload} step is reached; it is Java-only and not a portable
         * definition. The report it returns is a claim, surfaced as {@link RunHandle.Result#report()}; the verdict is
         * decided on the backend's recorded evidence.
         */
        public <R extends WorkloadObservations> RunHandle<R> start(NativeDefinition<R> definition, RunOptions options, Workload<R> workload) {
            var target = options.target();
            var report = new AtomicReference<R>();
            var bound = bind(definition.scenario(), target);
            var driver = driver(definition, workload, report);
            var version = new BackendVersionObserver();
            return submit(new RunHandle<>(provenanceOf(definition.scenario(), target, false), version, p -> {
                var invalid = ScenarioValidation.validate(bound, StepScenarioRunner.withWorkload(driver));
                if (invalid.isPresent()) return new ScenarioResult(invalid.orElseThrow(), Optional.empty());
                var targetInvalid = ScenarioValidation.validateTarget(bound);
                if (targetInvalid.isPresent()) return new ScenarioResult(targetInvalid.orElseThrow(), Optional.empty());
                return KestrelBootstrap.executeScenarioOn(registry, target.backend(), target.options(), driver, version).run(bound, p);
            }, report::get, options.evidenceRetention()));
        }
        /** Starts, awaits for at most {@code awaitBound}, and closes the run. A timeout cancels and closes the run before the
         * {@link TimeoutException} propagates, so no run is left behind. Blocks the calling thread. */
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
    /** Non-secret identity of what was admitted and where it runs; target options and credentials never appear. */
    private static RunProvenance provenanceOf(PortableScenario definition, RunOptions options, Optional<String> revision,
            Map<String, String> parameters, Optional<ActorExecutorProvider.Descriptor> executor) {
        return new RunProvenance(definition.scenario().name(), revision, parameters, DefinitionDigest.of(definition),
                options.target().backend(), Optional.empty(), executor);
    }
    /** A catalogue entry's identity: the digest is of the entry's own definition (its revision and bound arguments included), the one
     * the remote host reports for a run created from it. */
    private static RunProvenance provenanceOf(Catalogue.Entry entry, RunOptions options, Optional<ActorExecutorProvider.Descriptor> executor) {
        return new RunProvenance(entry.definition().scenario().name(), Optional.of(entry.revision()), entry.arguments(), DefinitionDigest.of(entry),
                options.target().backend(), Optional.empty(), executor);
    }
    /** A scenario with no workload is a portable definition without one and has a digest; a native definition's workload is a callback,
     * which has none, so it says so. */
    private static RunProvenance provenanceOf(Scenario scenario, ExecutionTarget target) {
        return provenanceOf(scenario, target, true);
    }
    private static RunProvenance provenanceOf(Scenario scenario, ExecutionTarget target, boolean portable) {
        Optional<String> digest = Optional.empty();
        if (portable) {
            try { digest = DefinitionDigest.of(new PortableScenario(scenario, false, Optional.empty())); }
            catch (IllegalArgumentException notPortable) { /* not a portable definition (the run is refused as Invalid): it has no digest */ }
        }
        return new RunProvenance(scenario.name(), Optional.empty(), Map.of(), digest, target.backend(), Optional.empty(), Optional.empty());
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
    /** Throws {@link AssertionError} carrying the outcome unless it is {@link ScenarioOutcome.Passed}. Every other
     * outcome, including {@code Unsupported}, {@code Inapplicable} and {@code Cancelled}, fails the assertion. */
    public static void assertPassed(ScenarioResult result) {
        if (!(result.outcome() instanceof ScenarioOutcome.Passed)) throw new AssertionError(result.outcome());
    }
    /**
     * Seals admission, then cancels every run still active and waits for it, closes the cluster handles that are still
     * open, and closes the registry if the facade owns it. Waits are bounded (15 seconds per run, and for cluster openings
     * still in progress). A cluster that finishes opening after this call begins is closed rather than returned.
     *
     * <p>Cleanup continues past individual failures; if any step failed, an {@link IllegalStateException} with those
     * failures suppressed is thrown at the end. The caller's interrupt status is preserved. A run that was cancelled ends
     * as {@code Cancelled} (or an infrastructure error if cleanup failed), never as a pass. The facade stays closed.
     */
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
