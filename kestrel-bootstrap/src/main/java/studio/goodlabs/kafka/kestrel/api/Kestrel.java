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
import studio.goodlabs.kafka.kestrel.bootstrap.BackendRegistry;
import studio.goodlabs.kafka.kestrel.bootstrap.KestrelBootstrap;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterRequest;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProfile;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioResult;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;

/** Consumer entry point; the registry and existing runner remain the resource and semantic authorities. */
public final class Kestrel implements AutoCloseable {
    private final BackendRegistry registry;
    private final ExecutionTarget defaultTarget;
    private final boolean ownsRegistry;
    private final Set<RunHandle<?>> runs = new LinkedHashSet<>();
    private final Set<ClusterHandle> clusters = new LinkedHashSet<>();
    private boolean closed;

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
        public Kestrel build() { return new Kestrel(registry == null ? BackendRegistry.discover() : registry, registry == null, target); }
    }
    public CatalogueAccess catalogue() { return new CatalogueAccess(); }
    public ScenarioAccess scenarios() { return new ScenarioAccess(); }
    public ClusterAccess clusters() { return new ClusterAccess(); }
    public Set<String> backends() { return registry.names(); }
    public static final class CatalogueAccess {
        public List<Catalogue.Entry> list() { return Catalogue.list(); }
        public Catalogue.Entry get(String id, String revision) { return bind(id, revision, Map.of()); }
        public Catalogue.Entry bind(String id, String revision, Map<String, String> args) { return Catalogue.instantiate(id, revision, args); }
    }
    private ExecutionTarget target() { return Objects.requireNonNull(defaultTarget, "no default execution target configured"); }
    private void ensureOpen() { if (closed) throw new IllegalStateException("KESTREL environment is closed"); }

    public final class ClusterAccess {
        public ClusterOpening tryOpen(ClusterRequest request) { return tryOpen(request, target()); }
        public ClusterOpening tryOpen(ClusterRequest request, ExecutionTarget target) {
            synchronized (Kestrel.this) { ensureOpen(); }
            var opening = KestrelBootstrap.openCluster(registry, target.backend(), target.options()).open(
                    new ClusterRequest(target.bind(request.cluster()), request.requirements(), request.compatibility()));
            if (opening instanceof ClusterOpening.Opened opened) {
                synchronized (Kestrel.this) {
                    if (closed) { opened.handle().close(); return new ClusterOpening.Cancelled("environment closed during opening"); }
                    clusters.add(opened.handle());
                }
            }
            return opening;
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
        public Optional<ScenarioOutcome> validate(Scenario scenario) { return validateWith(scenario, StepScenarioRunner.withoutWorkload()); }
        public <R extends WorkloadObservations> Optional<ScenarioOutcome> validateBinding(NativeDefinition<R> def, Workload<R> workload) {
            return validateWith(def.scenario(), StepScenarioRunner.withWorkload(driver(def, workload, new AtomicReference<>())));
        }
        public RunHandle<WorkloadObservations> start(Scenario scenario) { return start(scenario, target()); }
        public RunHandle<WorkloadObservations> start(Scenario scenario, ExecutionTarget target) {
            var bound = bind(scenario, target);
            return submit(new RunHandle<>(p -> KestrelBootstrap.executeScenarioOn(registry, target.backend(), target.options()).run(bound, p), () -> null));
        }
        public <R extends WorkloadObservations> RunHandle<R> start(NativeDefinition<R> definition, Workload<R> workload) { return start(definition, target(), workload); }
        public <R extends WorkloadObservations> RunHandle<R> start(NativeDefinition<R> definition, ExecutionTarget target, Workload<R> workload) {
            var report = new AtomicReference<R>();
            var bound = bind(definition.scenario(), target);
            var driver = driver(definition, workload, report);
            return submit(new RunHandle<>(p -> KestrelBootstrap.executeScenarioOn(registry, target.backend(), target.options(), driver).run(bound, p), report::get));
        }
        public ScenarioResult run(Scenario scenario, ExecutionTarget target, Duration awaitBound) throws InterruptedException, TimeoutException {
            try (var run = start(scenario, target)) { return run.await(awaitBound).scenario(); }
        }
        public <R extends WorkloadObservations> RunHandle.Result<R> run(NativeDefinition<R> def, ExecutionTarget target, Workload<R> workload, Duration awaitBound) throws InterruptedException, TimeoutException {
            try (var run = start(def, target, workload)) { return run.await(awaitBound); }
        }
    }
    private static Optional<ScenarioOutcome> validateWith(Scenario scenario, StepScenarioRunner runner) {
        if (scenario.isResolved()) return Optional.of(new ScenarioOutcome.Invalid("submit all variants, not a resolved scenario"));
        if (!scenario.hasVariants()) return runner.validate(scenario);
        for (var v : scenario.variants()) {
            var invalid = runner.validate(scenario.resolve(v));
            if (invalid.isPresent()) return invalid;
        }
        return Optional.empty();
    }
    private static Scenario bind(Scenario scenario, ExecutionTarget target) {
        return new Scenario(scenario.name(), target.bind(scenario.cluster()), scenario.requirements(), scenario.steps(), scenario.assertions(),
                scenario.deadline(), scenario.compatibility(), scenario.variants(), scenario.premises(), scenario.resolvedFrom());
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
        ensureOpen(); runs.removeIf(r -> r.state() == RunHandle.State.TERMINAL); runs.add(run); run.start(); return run;
    }
    public static void assertPassed(ScenarioResult result) {
        if (!(result.outcome() instanceof ScenarioOutcome.Passed)) throw new AssertionError(result.outcome());
    }
    @Override public void close() {
        List<RunHandle<?>> active;
        List<ClusterHandle> handles;
        synchronized (this) { closed = true; active = new ArrayList<>(runs); handles = new ArrayList<>(clusters); }
        active.forEach(RunHandle::cancel);
        var failures = new ArrayList<RuntimeException>();
        for (var run : active) { try { run.close(); synchronized (this) { runs.remove(run); } } catch (RuntimeException e) { failures.add(e); } }
        for (var cluster : handles) { try { cluster.close(); synchronized (this) { clusters.remove(cluster); } } catch (RuntimeException e) { failures.add(e); } }
        if (ownsRegistry) { try { registry.close(); } catch (RuntimeException e) { failures.add(e); } }
        if (!failures.isEmpty()) { var failure = new IllegalStateException("environment cleanup incomplete"); failures.forEach(failure::addSuppressed); throw failure; }
    }
}
