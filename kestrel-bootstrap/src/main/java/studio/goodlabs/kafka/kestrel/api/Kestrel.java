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
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import studio.goodlabs.kafka.kestrel.application.port.Spi;
import studio.goodlabs.kafka.kestrel.application.port.in.ClusterHandle;
import studio.goodlabs.kafka.kestrel.application.port.in.ClusterOpening;
import studio.goodlabs.kafka.kestrel.application.port.out.WorkloadDriver;
import studio.goodlabs.kafka.kestrel.application.service.StepScenarioRunner;
import studio.goodlabs.kafka.kestrel.application.service.ScenarioValidation;
import studio.goodlabs.kafka.kestrel.application.service.ExternalWorkloadControl;
import studio.goodlabs.kafka.kestrel.domain.scenario.ElapsedIntervals;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorReportContract;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload;
import studio.goodlabs.kafka.kestrel.domain.outcome.UnsupportedStage;
import studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario;
import studio.goodlabs.kafka.kestrel.bootstrap.BackendRegistry;
import studio.goodlabs.kafka.kestrel.api.spi.KestrelBootstrap;
import studio.goodlabs.kafka.kestrel.definition.DefinitionDigest;
import studio.goodlabs.kafka.kestrel.application.service.ScenarioComposition;
import studio.goodlabs.kafka.kestrel.domain.scenario.Derivation;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterRequest;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProfile;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioResult;
import studio.goodlabs.kafka.kestrel.domain.scenario.Arguments;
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
 * under test; {@link #scenarios()} judges and runs an {@link ExecutionRequest} (definition x target x binding x policy) on
 * the runner, with a native {@link Workload}, a managed or consumer-bound {@link OperationBinding} or a consumer-driven {@link ExternalRun};
 * {@link #catalogue()} discovers and binds the built-in recipes. Which backend a run uses is an execution choice carried by
 * the request's {@link ExecutionTarget}, never part of the definition. The builder's default target is used by the cluster
 * methods that take none and throws {@link NullPointerException} if none was configured.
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
    static String digestOf(PortableScenario definition) {
        return DefinitionDigest.of(definition).orElseThrow(() -> new IllegalArgumentException(
                "the definition uses something the canonical vocabulary does not carry, so it has no digest to record as lineage"));
    }

    static String digestOf(Catalogue.Entry entry) {
        return DefinitionDigest.of(entry).orElseThrow(() -> new IllegalArgumentException(
                "the catalogue entry uses something the canonical vocabulary does not carry, so it has no digest to record as lineage"));
    }

    private final BackendRegistry registry;
    private final ExecutionTarget defaultTarget;
    private final boolean ownsRegistry;
    private final ManagedExecutorRegistry managed;
    /** The time of the runs this facade starts: the system's, unless a test in this package controls it. */
    private final studio.goodlabs.kafka.kestrel.application.service.TimeSource time;
    private final Set<RunHandle<?>> runs = new LinkedHashSet<>();
    private final Set<ClusterHandle> clusters = new LinkedHashSet<>();
    private boolean closed;
    private int openingClusters;

    private Kestrel(BackendRegistry registry, boolean ownsRegistry, ExecutionTarget target, ManagedExecutorRegistry managed,
            studio.goodlabs.kafka.kestrel.application.service.TimeSource time) {
        this.time = time;
        this.registry = registry; this.ownsRegistry = ownsRegistry; this.defaultTarget = target; this.managed = managed;
    }
    /** A new builder. Nothing is discovered or started until {@link Builder#build()}. */
    public static Builder builder() { return new Builder(); }
    /** Not thread-safe; configure it on one thread. */
    public static final class Builder {
        private BackendRegistry registry;
        private ExecutionTarget target;
        private final List<ActorExecutorProvider> providers = new ArrayList<>();
        private ManagedExecutorRegistry executors;
        private studio.goodlabs.kafka.kestrel.application.service.TimeSource time = studio.goodlabs.kafka.kestrel.application.service.TimeSource.system();
        /** The time the runs of this facade measure their deadlines and elapsed-time obligations on. Not public: only a test of the run's temporal behaviour controls it. */
        Builder time(studio.goodlabs.kafka.kestrel.application.service.TimeSource value) { time = Objects.requireNonNull(value); return this; }
        /** The target used by the cluster methods that take none. Optional: without it those methods throw
         * {@link NullPointerException}; an {@link ExecutionRequest} always names its own target. */
        public Builder defaultTarget(ExecutionTarget value) { target = Objects.requireNonNull(value); return this; }
        /** Explicit borrowed registry: closing this facade never closes the shared registry, which stays with its
         * owner. Without this call {@link #build()} discovers a registry that the facade owns and closes. */
        public Builder sharedRegistry(BackendRegistry value) { registry = Objects.requireNonNull(value); return this; }
        /** Register a locally installed managed executor. A duplicate exact reference is invalid. Nothing is selected,
         * discovered or loaded implicitly: an unregistered executor does not exist for this facade. */
        @Spi
        public Builder actorExecutor(ActorExecutorProvider provider) {
            Objects.requireNonNull(provider, "provider");
            if (executors != null) throw new IllegalStateException("an allowlist of providers was already supplied");
            var reference = Objects.requireNonNull(provider.descriptor(), "provider descriptor").reference();
            if (providers.stream().anyMatch(p -> p.descriptor().reference().equals(reference)))
                throw new IllegalArgumentException("duplicate managed executor " + reference.id() + "@" + reference.revision());
            providers.add(provider);
            return this;
        }
        /** Use an existing allowlist of providers (the one a host composition root shares with its remote surface) instead of registering
         * them one by one. Mutually exclusive with {@link #actorExecutor}. */
        @Spi
        public Builder managedExecutors(ManagedExecutorRegistry value) {
            Objects.requireNonNull(value, "value");
            if (!providers.isEmpty()) throw new IllegalStateException("providers were already registered one by one");
            executors = value;
            return this;
        }
        /** Builds the facade. Without {@link #sharedRegistry} it discovers the backends on the classpath, which the
         * facade then owns. */
        public Kestrel build() {
            return new Kestrel(registry == null ? BackendRegistry.discover() : registry, registry == null, target,
                    executors != null ? executors : ManagedExecutorRegistry.of(providers), time);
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
        public List<Catalogue.Descriptor> descriptors() { return Catalogue.descriptors(); }
        /** Exact reference only. An unknown reference is {@link java.util.NoSuchElementException}, never a latest revision. */
        public Catalogue.Descriptor describe(Catalogue.Reference reference) { return Catalogue.describe(reference); }
        /** Bind all arguments through the domain factory the remote InstantiateScenario also uses. An unknown
         * reference is {@link java.util.NoSuchElementException}; a missing, unknown or invalid argument is
         * {@link IllegalArgumentException}. The entry retains every canonical bound argument, defaults included. */
        public Catalogue.Entry instantiate(Catalogue.Reference reference, Arguments arguments) {
            Objects.requireNonNull(arguments, "arguments");
            Catalogue.describe(reference);
            return Catalogue.instantiate(reference.id(), reference.revision(), arguments.asMap());
        }
    }
    /** Wires the backend of the target and runs the scenario on it. A registry that refuses the name or the options of the target is
     * refused the way a preflight at target depth reports it: {@code Invalid}, nothing ran. */
    private ScenarioResult onBackend(ExecutionTarget target, java.util.function.Supplier<studio.goodlabs.kafka.kestrel.application.port.in.ExecuteScenario> wiring,
            Scenario bound, studio.goodlabs.kafka.kestrel.application.port.in.StepProgress progress) {
        final studio.goodlabs.kafka.kestrel.application.port.in.ExecuteScenario executing;
        try { executing = wiring.get(); }
        catch (IllegalArgumentException refused) {
            return new ScenarioResult(RequestAdmission.backendRefusal(target.backend(), registry.names(), refused).outcome(), Optional.empty());
        }
        return executing.run(bound, progress);
    }
    /** The static question of a target, asked of the actual registry: nothing is provisioned, and a backend that cannot be reached is
     * not a refusal. A name or options the registry refuses is {@link RequestAdmission.TargetRefused}. */
    private studio.goodlabs.kafka.kestrel.application.service.TargetAdmission.Result askTarget(ExecutionTarget target, Scenario bound) {
        final studio.goodlabs.kafka.kestrel.application.port.out.ClusterBackend backend;
        try { backend = registry.create(target.backend(), target.options()); }
        catch (IllegalArgumentException refused) { throw RequestAdmission.backendRefusal(target.backend(), registry.names(), refused); }
        catch (studio.goodlabs.kafka.kestrel.application.port.out.BackendError unreachable) {
            return new studio.goodlabs.kafka.kestrel.application.service.TargetAdmission.Result(Optional.empty(),
                    Optional.of(unreachable.getClass().getSimpleName() + ": " + unreachable.getMessage()));
        }
        return studio.goodlabs.kafka.kestrel.application.service.TargetAdmission.check(backend,
                new studio.goodlabs.kafka.kestrel.adapters.compatibility.VerifiedCompatibilityRegistry(), bound);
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
     * Judges and executes {@link ExecutionRequest}s. {@link #start(ExecutionRequest.Hosted) start} returns at once with a
     * {@link RunHandle}, and {@link #startExternal startExternal} with an {@link ExternalRun}, each owning the execution on a
     * thread of its own; the handle's {@link RunHandle#await await} is bounded and is not cancellation. {@link #run} is the
     * blocking convenience: it starts, awaits and closes.
     *
     * <p>Admission is shared by all modes and is the one {@link #preflight} reports. A definition that is invalid, a binding that
     * does not match it, a plan the executor cannot honour or a target that cannot carry it ends the run with a terminal
     * {@code Invalid} or {@code Unsupported} outcome rather than an exception, before any cluster is provisioned. A backend
     * capability or a Kafka target the scenario does not apply to is decided on the negotiated target and ends the run
     * {@code Unsupported}, {@code Inapplicable} or {@code InfrastructureError}. Naming a managed executor nothing registered is
     * {@link java.util.NoSuchElementException}, before any run exists.
     *
     * <p>Both {@code start} methods throw {@link IllegalStateException} once the facade is closed.
     */
    public final class ScenarioAccess {
        /** Pure definition admission and requirement inspection. Invalid definitions throw {@link IllegalArgumentException};
         * this neither establishes backend support nor asserts that a workload can execute. */
        public ScenarioRequirements inspect(PortableScenario definition) { return ScenarioValidation.inspect(definition); }
        /**
         * An additive extension (consolidation design 5.5, #525 S6): add steps at named pauses, actions at named anchors and assertions
         * without editing or weakening the base. The original obligations and the original execution contract are preserved, so an
         * inserted step or action must be classified {@code NONE} or {@code READ_ONLY} and have an empty interference footprint or one
         * covered by an {@link studio.goodlabs.kafka.kestrel.domain.scenario.InsertionSlot} the base declares at that anchor; a slot is a
         * contract its author declares, backed by fixtures, not a proof of noninterference. Otherwise the refusal says to
         * {@linkplain #derive derive} a definition. The output has its own name and digest and records the base's digest as lineage.
         * No target, workload implementation, provisioning or side effects; validates the complete result.
         *
         * <p>A base without a catalogue origin is identified by the digest of its label-free authored form; use
         * {@link #compose(Catalogue.Entry, ScenarioExtension)} for an instantiated catalogue entry, which is what a remote client composes.
         *
         * @throws IllegalArgumentException atomically, when the extension is refused or the result is invalid
         */
        public PortableScenario compose(PortableScenario base, ScenarioExtension extension) {
            return ScenarioComposition.extend(base, extension, digestOf(base));
        }

        /** As {@link #compose(PortableScenario, ScenarioExtension)} for an instantiated catalogue entry: the lineage names the entry's own digest. */
        public PortableScenario compose(Catalogue.Entry base, ScenarioExtension extension) {
            return ScenarioComposition.extend(base.definition(), extension, digestOf(base));
        }

        /**
         * A derived definition: any deliberate behavioural change, with recorded lineage and no inherited promise. It is renamed, it
         * judges only the base assertions its author restates, it inherits no insertion slot and it is never presented as the
         * original exact definition. Build the request with {@link Derivation#from}.
         */
        public PortableScenario derive(Derivation derivation) {
            return ScenarioComposition.derive(derivation, derivation.origin().map(Kestrel::digestOf).orElseGet(() -> digestOf(derivation.base())));
        }
        /** Snapshot of locally registered providers sorted by reference: not an assertion of per-plan support. */
        public List<ActorExecutorProvider.Descriptor> executors() { return managed.descriptors(); }

        /**
         * What can be said about the request without provisioning anything: no backend is launched, no cluster opened and no
         * client created. The report is per part (definition, binding, executor, target); {@link Preflight.Status#ESTABLISHED}
         * means no known refusal, never that the run will pass. A present {@link Preflight#refusal()} is the terminal outcome
         * a start would end with. A start repeats every check and trusts nothing a preflight said.
         */
        public Preflight preflight(ExecutionRequest request) { return preflight(request, Preflight.Depth.STRUCTURAL); }

        /**
         * As {@link #preflight(ExecutionRequest)} at the chosen depth. At {@link Preflight.Depth#TARGET} the request's target is also
         * asked of the actual backend registry and of the backend's own static answer (see {@link Preflight}); that may start the
         * backend's sidecar but never opens a cluster, and a request already refused before its target is not sent to a backend.
         * It is the question a run asks before it provisions, so a refusal reported here is the outcome a start ends with.
         */
        public Preflight preflight(ExecutionRequest request, Preflight.Depth depth) {
            Objects.requireNonNull(request, "request");
            Objects.requireNonNull(depth, "depth");
            try { return RequestAdmission.judge(request, executorOf(request), depth, Kestrel.this::askTarget); }
            catch (NoSuchElementException unknown) {
                return RequestAdmission.unknownExecutor(request, ((HostedBinding.Managed) ((ExecutionRequest.Hosted<?>) request).binding()).executor(), depth);
            }
        }

        /**
         * Starts a run whose lifecycle KESTREL drives to the end: native workload, managed or supplied executor, or none. Returns
         * once the run is submitted. The report a workload returns is a claim, surfaced as {@link RunHandle.Result#report()};
         * the verdict is decided on the backend's recorded evidence.
         *
         * @throws java.util.NoSuchElementException a managed executor reference nothing registered
         * @throws IllegalStateException the facade is closed
         */
        @SuppressWarnings("unchecked")
        public <R extends WorkloadObservations> RunHandle<R> start(ExecutionRequest.Hosted<R> request) {
            Objects.requireNonNull(request, "request");
            var executor = executorOf(request);
            var provenance = provenanceOf(request, request.binding() instanceof HostedBinding.Managed reference
                    ? Optional.of(managed.descriptor(reference.executor())) : Optional.empty());
            var target = request.target();
            var version = new BackendVersionObserver();
            var policy = request.policy();
            var binding = request.binding();
            if (binding instanceof HostedBinding.NativeWorkload<R> workload && request.definition() instanceof DefinitionSource.Native<?> source) {
                var report = new AtomicReference<R>();
                var nativeDefinition = (NativeDefinition<R>) source.definition();
                var driver = driver(nativeDefinition, workload.workload(), report);
                return submit(new RunHandle<>(provenance, version, progress -> {
                    var refusal = RequestAdmission.refusal(request, executor);
                    if (refusal.isPresent()) return new ScenarioResult(refusal.orElseThrow(), Optional.empty());
                    var bound = nativeDefinition.scenario().withCluster(target.bind(nativeDefinition.scenario().cluster()));
                    return onBackend(target, () -> executeOn(target, driver, null, version), bound, progress);
                }, report::get, policy));
            }
            if (binding instanceof HostedBinding.None && request.definition() instanceof DefinitionSource.Portable source) {
                return (RunHandle<R>) submit(new RunHandle<WorkloadObservations>(provenance, version, progress -> {
                    var refusal = RequestAdmission.refusal(request, executor);
                    if (refusal.isPresent()) return new ScenarioResult(refusal.orElseThrow(), Optional.empty());
                    var scenario = source.definition().scenario();
                    var bound = scenario.withCluster(target.bind(scenario.cluster()));
                    return onBackend(target, () -> KestrelBootstrap.executeScenarioOn(registry, target.backend(), target.options(), version), bound, progress);
                }, () -> null, policy));
            }
            if ((binding instanceof HostedBinding.Managed || binding instanceof HostedBinding.Operations)
                    && request.definition() instanceof DefinitionSource.Portable source)
                return (RunHandle<R>) startActors(request, source.definition(), executor.orElseThrow(), provenance, version);
            // A combination with no execution (a native definition with a portable binding, or the reverse): the run is refused, never executed.
            var refusal = RequestAdmission.refusal(request, executor).orElseThrow();
            return submit(new RunHandle<R>(provenance, version, progress -> new ScenarioResult(refusal, Optional.empty()), () -> null, policy));
        }
        private RunHandle<WorkloadObservations> startActors(ExecutionRequest.Hosted<?> request, PortableScenario definition,
                OperationBinding executor, RunProvenance provenance, BackendVersionObserver version) {
            var report = new AtomicReference<WorkloadObservations>();
            var target = request.target();
            var log = new RunEventLog();
            var hosting = request.binding() instanceof HostedBinding.Operations operations
                    ? new ManagedActorExecution.Hosting(true, operations.interventions()) : ManagedActorExecution.Hosting.MANAGED;
            return submit(new RunHandle<>(provenance, version, progress -> {
                var refusal = RequestAdmission.refusal(request, Optional.of(executor));
                if (refusal.isPresent()) return new ScenarioResult(refusal.orElseThrow(), Optional.empty());
                var bound = definition.bindTarget(target.bind(definition.scenario().cluster()));
                var driver = ManagedActorExecution.driver(definition.actorPlan().orElseThrow(), executor, hosting,
                        ManagedActorExecution.RunContext.of(definition, new ManagedActorExecution.Lane() {
                            @Override public void arrived(String checkpoint) { log.checkpointArrived(checkpoint); }
                            @Override public void resumed(String checkpoint) { log.checkpointResumed(checkpoint); }
                            @Override public void interventionRecorded(String checkpoint) { log.interventionRecorded(checkpoint); }
                        }),
                        completion -> report.set(completion.observations().orElseGet(ExternalWorkloadControl.Done::new)));
                return onBackend(target, () -> executeOn(target, driver, null, version), bound, progress);
            }, report::get, request.policy(), () -> {}, () -> {}, log));
        }
        /**
         * The Java caller drives the declared operations through native clients, using the same control lane as remote
         * execution. Returns once the run is submitted; the run then waits for the caller's checkpoint arrivals, barrier
         * signals and completion through the returned {@link ExternalRun}, which owns the run. The caller's client I/O is its
         * own responsibility and is not evidence; the engine owns mutation, resume permission and the verdict. A binding that
         * does not match the definition, or a malformed target binding, is a terminal {@code Invalid} on the run, not an
         * exception.
         */
        public ExternalRun startExternal(ExecutionRequest.External request) {
            Objects.requireNonNull(request, "request");
            var definition = request.definition().definition();
            var binding = request.binding();
            var target = request.target();
            var monitor = new Object();
            var log = new RunEventLog();
            var control = new ExternalWorkloadControl<ExternalRun.Completion>(monitor, binding.client(), definition.externalBarriers(), ElapsedIntervals.totalMillis(definition.actorPlan()), log::controlChanged);
            var version = new BackendVersionObserver();
            var run = new RunHandle<WorkloadObservations>(provenanceOf(request, Optional.empty()), version, progress -> {
                var refusal = RequestAdmission.refusal(request, Optional.empty());
                if (refusal.isPresent()) return new ScenarioResult(refusal.orElseThrow(), Optional.empty());
                var bound = definition.bindTarget(target.bind(definition.scenario().cluster()));
                return onBackend(target, () -> executeOn(target, control, control, version), bound, progress);
            }, () -> control.observations().orElse(null), request.policy(), control::cancel, control::terminate, log);
            submit(run);
            return new ExternalRun(monitor, control, run, log, definition, binding);
        }

        /** Starts the request, awaits it for at most {@code awaitBound} and closes the run. If the await times out, the run is
         * cancelled and closed before the {@link TimeoutException} propagates, so no run is left behind. Blocks the calling thread. */
        public <R extends WorkloadObservations> RunHandle.Result<R> run(ExecutionRequest.Hosted<R> request, Duration awaitBound)
                throws InterruptedException, TimeoutException {
            try (var run = start(request)) { return run.await(awaitBound); }
        }

        /** The executor a managed or operations binding resolves to, empty for every other binding. A managed reference nothing
         * registered is {@link NoSuchElementException}. */
        private Optional<OperationBinding> executorOf(ExecutionRequest request) {
            if (!(request instanceof ExecutionRequest.Hosted<?> hosted)) return Optional.empty();
            if (hosted.binding() instanceof HostedBinding.Managed binding) return Optional.of(managed.create(binding.executor()));
            if (hosted.binding() instanceof HostedBinding.Operations binding) return Optional.of(binding.binding());
            return Optional.empty();
        }
    }
    /**
     * The scenario service of one run that has a workload, built as {@link KestrelBootstrap} builds it but measuring the run's deadlines, waits and
     * elapsed-time obligations on this facade's own time. The public SPI cannot take that time (ADR-0008: a public signature names no internal type), so
     * the facade wires it itself; {@code signals} is the lane that grants external barriers, absent for a run that has none.
     */
    private studio.goodlabs.kafka.kestrel.application.port.in.ExecuteScenario executeOn(ExecutionTarget target,
            studio.goodlabs.kafka.kestrel.application.port.out.WorkloadDriver workload,
            studio.goodlabs.kafka.kestrel.application.port.out.ExternalSignals signals, java.util.function.Consumer<Optional<String>> implementationVersion) {
        var runner = studio.goodlabs.kafka.kestrel.application.service.StepScenarioRunner.withWorkload(workload);
        if (signals != null) runner = runner.withSignals(signals);
        runner = runner.withTimeSource(time);
        var backend = registry.create(target.backend(), target.options());
        Optional<String> version;
        try {
            version = backend.implementationVersion();
        } catch (RuntimeException unreachable) {
            // Not knowing is not a failure of this call: a backend that cannot be reached fails the run that needs it, with its own cause.
            version = Optional.empty();
        }
        implementationVersion.accept(version);
        return registry.track(new studio.goodlabs.kafka.kestrel.application.service.ScenarioExecutionService(backend, runner,
                new studio.goodlabs.kafka.kestrel.adapters.compatibility.VerifiedCompatibilityRegistry()));
    }
    /** Non-secret identity of what was admitted and where it runs; target options and credentials never appear. A catalogue entry's
     * identity is the one the entry carries (revision, bound arguments, and the digest of the entry's own definition, the one the
     * remote host reports for a run created from it); a definition built by hand claims no revision. A native definition's workload
     * is a callback, which has no digest, so it says so. */
    private static RunProvenance provenanceOf(ExecutionRequest request, Optional<ActorExecutorProvider.Descriptor> executor) {
        var backend = request.target().backend();
        if (request.definition() instanceof DefinitionSource.Native<?> source)
            return new RunProvenance(source.definition().scenario().name(), Optional.empty(), Map.of(), Optional.empty(), backend, Optional.empty(), executor, Optional.empty());
        var source = (DefinitionSource.Portable) request.definition();
        var name = source.definition().scenario().name();
        if (source.origin().isEmpty())
            return new RunProvenance(name, Optional.empty(), Map.of(), DefinitionDigest.of(source.definition()), backend, Optional.empty(), executor, source.definition().lineage());
        var entry = source.origin().orElseThrow();
        return new RunProvenance(name, Optional.of(entry.revision()), entry.arguments(), DefinitionDigest.of(entry), backend, Optional.empty(), executor, entry.definition().lineage());
    }
    static <R extends WorkloadObservations> WorkloadDriver.Cooperative driver(NativeDefinition<R> def, Workload<R> workload, AtomicReference<R> report) {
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
                    long remaining = RunPolicy.DEFAULT_CLEANUP_BOUND.toNanos() - (System.nanoTime() - started);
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
