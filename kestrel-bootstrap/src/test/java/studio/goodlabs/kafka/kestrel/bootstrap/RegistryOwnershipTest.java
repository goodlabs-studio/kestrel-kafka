// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.bootstrap;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import studio.goodlabs.kafka.kestrel.determinism.ManualTimeSource;
import studio.goodlabs.kafka.kestrel.determinism.VirtualWaits;
import studio.goodlabs.kafka.kestrel.application.port.in.ClusterHandle;
import studio.goodlabs.kafka.kestrel.application.port.in.ClusterOpening;
import studio.goodlabs.kafka.kestrel.application.port.in.ExecuteScenario;
import studio.goodlabs.kafka.kestrel.application.port.in.OpenCluster;
import studio.goodlabs.kafka.kestrel.application.port.out.ArmedRule;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendProvider;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterBackend;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterMutationPort;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterObservationPort;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.FaultInjectionPort;
import studio.goodlabs.kafka.kestrel.application.port.out.PreflightResult;
import studio.goodlabs.kafka.kestrel.application.port.out.ResourceScope;
import studio.goodlabs.kafka.kestrel.application.port.out.StateInspectionPort;
import studio.goodlabs.kafka.kestrel.domain.capability.BackendCapabilities;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.cluster.BootstrapEndpoints;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterRequest;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSessionId;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioResult;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;
import studio.goodlabs.kafka.kestrel.domain.state.StateRequest;
import studio.goodlabs.kafka.kestrel.api.spi.KestrelBootstrap;

/**
 * The registry owns what is started through it (ADR-0014, C2), proved against a backend the test
 * controls: no process, so these guarantees do not depend on how a real backend is launched.
 */
@Timeout(60)
class RegistryOwnershipTest {

    private static final ClusterSpecification SPEC =
            new ClusterSpecification(1, List.of(new TopicSpec("t", 1)), KafkaTarget.of(3, 7));

    /** A backend whose starts can be suspended and whose closes can be made to fail. */
    private static final class ControllableBackend implements ClusterBackend {
        /** A test double or stub states no implementation version: unknown, explicitly. */
        @Override public java.util.Optional<String> implementationVersion() { return java.util.Optional.empty(); }


        final AtomicInteger starts = new AtomicInteger();
        final AtomicInteger closes = new AtomicInteger();
        final List<String> events = Collections.synchronizedList(new ArrayList<>());
        final AtomicInteger closeFailures = new AtomicInteger();
        volatile CountDownLatch startReached;
        volatile CountDownLatch startRelease;
        volatile CountDownLatch closeReached;
        volatile CountDownLatch closeRelease;

        @Override
        public BackendCapabilities capabilities() {
            return BackendCapabilities.none();
        }

        @Override
        public PreflightResult preflight(ClusterSpecification spec, Set<CapabilityRequirement> required) {
            return new PreflightResult.Supported();
        }

        @Override
        public ClusterSession start(ClusterSpecification spec) {
            int n = starts.incrementAndGet();
            CountDownLatch reached = startReached;
            CountDownLatch release = startRelease;
            if (reached != null) {
                reached.countDown();
                await(release);
            }
            return new Session("session-" + n);
        }

        private final class Session implements ClusterSession {
            private final String name;
            private volatile boolean closed;

            Session(String name) {
                this.name = name;
            }

            @Override
            public ClusterSessionId id() {
                return new ClusterSessionId(name);
            }

            @Override
            public BootstrapEndpoints bootstrapEndpoints() {
                return new BootstrapEndpoints(List.of("localhost:0"));
            }

            @Override
            public BackendCapabilities runtimeCapabilities() {
                return BackendCapabilities.none();
            }

            @Override
            public FaultInjectionPort faults() {
                return new FaultInjectionPort() {
                    @Override
                    public ArmedRule arm(FaultRule rule) {
                        return ArmedRule.acknowledged(rule.id());
                    }

                    @Override
                    public void disarm(RuleId id) {}
                };
            }

            @Override
            public ClusterMutationPort mutations() {
                return (ClusterMutation mutation) -> {};
            }

            @Override
            public ClusterObservationPort observations() {
                return position -> (java.util.concurrent.Flow.Publisher<ScenarioEvent>) subscriber -> {};
            }

            @Override
            public StateInspectionPort state() {
                return (StateRequest request) -> {
                throw new BackendError.CapabilityMissing(
                        java.util.Set.of(studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities.STATE_INSPECTION),
                        "no state");
            };
            }

            @Override
            public void close() {
                CountDownLatch reached = closeReached;
                if (reached != null) {
                    reached.countDown();
                    await(closeRelease);
                }
                if (closeFailures.getAndUpdate(f -> f > 0 ? f - 1 : 0) > 0) {
                    throw new BackendError.Timeout("close of " + name + " not confirmed");
                }
                if (!closed) {
                    closed = true;
                    closes.incrementAndGet();
                    events.add("closed " + name);
                }
            }
        }
    }

    private static void await(CountDownLatch latch) {
        try {
            if (!latch.await(30, TimeUnit.SECONDS)) {
                throw new AssertionError("a latch was never released");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    private static BackendProvider providing(ControllableBackend backend) {
        return new BackendProvider() {
            @Override
            public String name() {
                return "controllable";
            }

            @Override
            public ClusterBackend create(Map<String, String> config) {
                return backend;
            }
        };
    }

    /** The shutdown bound of every registry here is measured on this time: it moves only when a test advances it. */
    private final ManualTimeSource time = new ManualTimeSource();

    private static final Duration BOUND = Duration.ofSeconds(5);

    private final ControllableBackend backend = new ControllableBackend();
    private final BackendRegistry registry =
            BackendRegistry.of(List.of(providing(backend)), Duration.ofSeconds(5), time);
    private final OpenCluster open = KestrelBootstrap.openCluster(registry, "controllable", Map.of());
    private final ExecutorService threads = Executors.newCachedThreadPool();

    @AfterEach
    void stopThreads() {
        VirtualWaits.assertQuiescent(threads, time);
    }

    private ClusterHandle opened(OpenCluster opener) {
        return opener.open(ClusterRequest.of(SPEC)).opened().orElseThrow();
    }

    /**
     * Returns once {@code shutdown} is blocked waiting for work in flight, within its bound: the time source holds a wait that ends
     * exactly {@code BOUND} after shutdown began, which is a state of the registry and not a duration. A shutdown that ends
     * instead did not wait for what it must wait for, and fails the test at once.
     */
    private void awaitDraining(Future<?> shutdown) throws Exception {
        VirtualWaits.blockedUntil(time, time.nanoTime() + BOUND.toNanos(), shutdown, "the shutdown, waiting for work in flight");
    }

    // --- sessions are owned, and shutdown releases them ---

    @Test
    void closingTheRegistryClosesEverySessionOutstandingAndTheirPortsThenThrowClosed() {
        ClusterHandle first = opened(open);
        ClusterHandle second = opened(open);

        registry.close();

        assertThat(backend.closes).hasValue(2);
        assertThatThrownBy(first::faults).isInstanceOf(BackendError.Closed.class);
        assertThatThrownBy(second::observations).isInstanceOf(BackendError.Closed.class);
        assertThat(registry.isClosed()).isTrue();
    }

    @Test
    void closingTheRegistryIsIdempotentAndAHandleClosedAfterwardsDoesNotCloseTwice() {
        ClusterHandle handle = opened(open);

        registry.close();
        registry.close();
        handle.close();

        assertThat(backend.closes).hasValue(1);
    }

    @Test
    void aSessionTheUserClosedIsNotClosedAgainByShutdown() {
        ClusterHandle handle = opened(open);
        handle.close();

        registry.close();

        assertThat(backend.closes).hasValue(1);
    }

    // --- nothing starts once the registry is closed ---

    @Test
    void anOpenerObtainedBeforeShutdownCannotStartASessionAfterIt() {
        registry.close();

        ClusterOpening opening = open.open(ClusterRequest.of(SPEC));

        assertThat(opening).isInstanceOfSatisfying(ClusterOpening.InfrastructureError.class, error ->
                assertThat(error.detail()).contains("closed"));
        assertThat(backend.starts).hasValue(0);
    }

    @Test
    void aScenarioExecutorObtainedBeforeShutdownCannotStartAfterItAndItIsNeverAPass() {
        ExecuteScenario execute = KestrelBootstrap.executeScenarioOn(registry, "controllable", Map.of());
        registry.close();

        ScenarioOutcome outcome = execute.execute(scenario());

        assertThat(outcome).isInstanceOf(ScenarioOutcome.InfrastructureError.class);
        assertThat(backend.starts).hasValue(0);
    }

    @Test
    void creatingABackendFromAClosedRegistryIsRefusedWithATypedError() {
        registry.close();

        assertThatThrownBy(() -> registry.create("controllable", Map.of())).isInstanceOf(BackendError.Closed.class);
    }

    private static Scenario scenario() {
        return new Scenario("s", SPEC, Set.of(), List.of(), List.of(), Duration.ofSeconds(5));
    }

    // --- shutdown racing a start ---

    @Test
    void aSessionBeingStartedWhenShutdownBeginsIsClosedByTheRegistryAndNeverEscapes() throws Exception {
        backend.startReached = new CountDownLatch(1);
        backend.startRelease = new CountDownLatch(1);
        Future<ClusterOpening> opening = threads.submit(() -> open.open(ClusterRequest.of(SPEC)));
        await(backend.startReached);

        Future<?> shutdown = threads.submit(registry::close);
        awaitDraining(shutdown);
        assertThat(shutdown.isDone()).as("shutdown waits for the start in flight").isFalse();

        backend.startRelease.countDown();

        assertThat(opening.get(30, TimeUnit.SECONDS)).isInstanceOf(ClusterOpening.InfrastructureError.class);
        shutdown.get(30, TimeUnit.SECONDS);
        assertThat(backend.starts).hasValue(1);
        assertThat(backend.closes).as("the session that came back late was released").hasValue(1);
    }

    @Test
    void aStartThatDoesNotFinishWithinTheBoundIsReportedAndTheLateSessionStillClosedOnArrival() throws Exception {
        BackendRegistry shortBound = BackendRegistry.of(List.of(providing(backend)), Duration.ofMillis(200), time);
        OpenCluster slowOpen = KestrelBootstrap.openCluster(shortBound, "controllable", Map.of());
        backend.startReached = new CountDownLatch(1);
        backend.startRelease = new CountDownLatch(1);
        Future<ClusterOpening> opening = threads.submit(() -> slowOpen.open(ClusterRequest.of(SPEC)));
        await(backend.startReached);

        // The shutdown waits exactly its 200 ms for the start in flight, and reports it then and not before.
        Throwable reported = VirtualWaits.endingExactlyAt(time, Duration.ofMillis(200), () -> {
            try {
                shortBound.close();
                return null;
            } catch (RegistryShutdownException e) {
                return e;
            }
        });
        assertThat(reported)
                .isInstanceOf(RegistryShutdownException.class)
                .hasSuppressedException(new IllegalStateException(
                        "1 start(s), 0 creation(s) and 0 scenario run(s) did not finish within PT0.2S"));

        backend.startRelease.countDown();
        assertThat(opening.get(30, TimeUnit.SECONDS)).isInstanceOf(ClusterOpening.InfrastructureError.class);
        assertThat(backend.closes).hasValue(1);
        shortBound.close();
    }

    // --- shutdown while a scenario runs ---

    @Test
    void aScenarioRunningWhenShutdownBeginsCannotReturnPassedEvenIfItsRunnerSaysItDid() throws Exception {
        CountDownLatch running = new CountDownLatch(1);
        CountDownLatch finish = new CountDownLatch(1);
        ClusterBackend owned = registry.create("controllable", Map.of());
        ExecuteScenario execute = registry.track(scenario -> {
            try (ClusterSession session = owned.start(scenario.cluster())) {
                assertThat(session.id().value()).isEqualTo("session-1");
                running.countDown();
                await(finish);
                return new ScenarioResult(new ScenarioOutcome.Passed(List.of()), Optional.empty());
            }
        });
        Future<ScenarioOutcome> run = threads.submit(() -> execute.execute(scenario()));
        await(running);

        Future<?> shutdown = threads.submit(registry::close);
        awaitDraining(shutdown); // the sessions are released before the shutdown waits for the run
        assertThat(backend.closes).as("the run's session was closed under it").hasValue(1);
        finish.countDown();

        assertThat(run.get(30, TimeUnit.SECONDS)).isInstanceOfSatisfying(ScenarioOutcome.Cancelled.class, cancelled ->
                assertThat(cancelled.detail()).contains("Passed"));
        shutdown.get(30, TimeUnit.SECONDS);
        assertThat(backend.closes).hasValue(1);
    }

    @Test
    void aScenarioThatFinishedBeforeShutdownKeepsItsOutcome() {
        ExecuteScenario execute = registry.track(
                scenario -> new ScenarioResult(new ScenarioOutcome.Passed(List.of()), Optional.empty()));

        ScenarioOutcome outcome = execute.execute(scenario());
        registry.close();

        assertThat(outcome).isInstanceOf(ScenarioOutcome.Passed.class);
    }

    // --- cleanup that fails is reported, not swallowed ---

    @Test
    void aSessionThatCannotBeClosedIsReportedStaysOwnedAndIsRetriedByTheNextClose() {
        opened(open);
        backend.closeFailures.set(1);

        assertThatThrownBy(registry::close)
                .isInstanceOf(RegistryShutdownException.class)
                .hasSuppressedException(new BackendError.Timeout("close of session-1 not confirmed"));
        assertThat(backend.closes).hasValue(0);

        registry.close();

        assertThat(backend.closes).hasValue(1);
        registry.close();
        assertThat(backend.closes).hasValue(1);
    }

    @Test
    void closersRunningTogetherAllReturnAndTheSessionIsClosedOnce() throws Exception {
        opened(open);
        int callers = 8;
        CountDownLatch go = new CountDownLatch(1);
        List<Future<?>> closes = new ArrayList<>();
        for (int i = 0; i < callers; i++) {
            closes.add(threads.submit(() -> {
                await(go);
                registry.close();
                return null;
            }));
        }
        go.countDown();
        for (Future<?> close : closes) {
            close.get(30, TimeUnit.SECONDS);
        }

        assertThat(backend.closes).hasValue(1);
    }

    // --- a start that comes back after shutdown began is part of the shutdown ---

    @Test
    void shutdownCannotCompleteWhileARefusedLateSessionIsStillBeingClosed() throws Exception {
        backend.startReached = new CountDownLatch(1);
        backend.startRelease = new CountDownLatch(1);
        Future<ClusterOpening> opening = threads.submit(() -> open.open(ClusterRequest.of(SPEC)));
        await(backend.startReached);
        Future<?> shutdown = threads.submit(registry::close);
        awaitDraining(shutdown);
        backend.closeReached = new CountDownLatch(1);
        backend.closeRelease = new CountDownLatch(1);

        backend.startRelease.countDown();
        await(backend.closeReached);
        // The late session is being released (its close is blocked) and the start stays counted as in flight until that close has
        // finished. The shutdown thread is asked for its state, not given a grace period: it is either still inside its bounded wait
        // for the work in flight, which is what must be observed here, or it has left that wait, which fails the check at once (a
        // wait that has ended is no longer registered with the time source). Nothing waits for a pause to show a defect.
        awaitDraining(shutdown);
        assertThat(shutdown.isDone()).as("the late session is still owned and being released").isFalse();
        backend.closeRelease.countDown();
        shutdown.get(30, TimeUnit.SECONDS);
        assertThat(opening.get(30, TimeUnit.SECONDS)).isInstanceOf(ClusterOpening.InfrastructureError.class);
        assertThat(backend.closes).hasValue(1);
        assertThat(registry.isClosed()).isTrue();
    }

    @Test
    void aLateSessionThatCouldNotBeClosedOnArrivalIsRetriedByShutdown() throws Exception {
        backend.startReached = new CountDownLatch(1);
        backend.startRelease = new CountDownLatch(1);
        Future<ClusterOpening> opening = threads.submit(() -> open.open(ClusterRequest.of(SPEC)));
        await(backend.startReached);
        Future<?> shutdown = threads.submit(registry::close);
        awaitDraining(shutdown);
        backend.closeFailures.set(1);

        backend.startRelease.countDown();

        assertThat(opening.get(30, TimeUnit.SECONDS)).isInstanceOf(ClusterOpening.InfrastructureError.class);
        shutdown.get(30, TimeUnit.SECONDS);
        assertThat(backend.closes).hasValue(1);
    }

    @Test
    void aLateSessionThatCannotBeClosedAtAllMakesShutdownFailAndStaysOwned() throws Exception {
        backend.startReached = new CountDownLatch(1);
        backend.startRelease = new CountDownLatch(1);
        Future<ClusterOpening> opening = threads.submit(() -> open.open(ClusterRequest.of(SPEC)));
        await(backend.startReached);
        Future<?> shutdown = threads.submit(registry::close);
        awaitDraining(shutdown);
        backend.closeFailures.set(2);

        backend.startRelease.countDown();
        opening.get(30, TimeUnit.SECONDS);

        assertThatThrownBy(() -> shutdown.get(30, TimeUnit.SECONDS))
                .hasRootCauseInstanceOf(RegistryShutdownException.class);
        assertThat(backend.closes).hasValue(0);

        registry.close();
        assertThat(backend.closes).hasValue(1);
    }

    @Test
    void shutdownThatLeavesSomethingOwnedAlwaysSaysSo() {
        opened(open);
        backend.closeFailures.set(1);

        assertThatThrownBy(registry::close).isInstanceOf(RegistryShutdownException.class);
        assertThat(registry.isClosed()).isTrue();
        // The failure is not swallowed on the next call either: it retries, and only then is it done.
        registry.close();
        assertThat(backend.closes).hasValue(1);
    }

    // --- what a provider owns is not released while a session may still depend on it ---

    @Test
    void aProvidersResourceIsKeptWhileASessionCouldNotBeClosedAndReleasedAfterItOnTheRetry() {
        Resource process = new Resource("process", backend.events);
        BackendRegistry owning = registryOwning(process);
        opened(KestrelBootstrap.openCluster(owning, "owning", Map.of()));
        backend.closeFailures.set(1);

        assertThatThrownBy(owning::close).isInstanceOf(RegistryShutdownException.class);
        assertThat(backend.events).as("the resource outlives a session still to be released").isEmpty();

        owning.close();

        assertThat(backend.events).containsExactly("closed session-1", "stopped process");
    }

    // --- a provider that is mid-creation when shutdown begins ---

    private BackendProvider slowCreating(CountDownLatch reached, CountDownLatch proceed, Resource resource) {
        return new BackendProvider() {
            @Override
            public String name() {
                return "slow";
            }

            @Override
            public ClusterBackend create(Map<String, String> config) {
                return backend;
            }

            @Override
            public ClusterBackend create(Map<String, String> config, ResourceScope scope) {
                reached.countDown();
                await(proceed);
                scope.own(resource);
                return backend;
            }
        };
    }

    @Test
    void aResourceHandedOverAfterShutdownBeganThatCannotBeClosedStaysOwnedAndShutdownRetriesIt() throws Exception {
        CountDownLatch reached = new CountDownLatch(1);
        CountDownLatch proceed = new CountDownLatch(1);
        Resource process = new Resource("process", backend.events);
        process.failures.set(1);
        BackendRegistry slow =
                BackendRegistry.of(List.of(slowCreating(reached, proceed, process)), Duration.ofSeconds(5), time);
        Future<?> creation = threads.submit(() -> slow.create("slow", Map.of()));
        await(reached);
        Future<?> shutdown = threads.submit(slow::close);
        awaitDraining(shutdown);
        assertThat(shutdown.isDone()).as("shutdown waits for the creation in flight").isFalse();

        proceed.countDown();

        assertThatThrownBy(() -> creation.get(30, TimeUnit.SECONDS)).hasRootCauseInstanceOf(BackendError.Closed.class);
        shutdown.get(30, TimeUnit.SECONDS);
        assertThat(backend.events).containsExactly("stopped process");
    }

    @Test
    void aResourceThatCannotBeClosedEvenOnRetryMakesShutdownFailAndIsReleasedByALaterClose() throws Exception {
        CountDownLatch reached = new CountDownLatch(1);
        CountDownLatch proceed = new CountDownLatch(1);
        Resource process = new Resource("process", backend.events);
        process.failures.set(2);
        BackendRegistry slow =
                BackendRegistry.of(List.of(slowCreating(reached, proceed, process)), Duration.ofSeconds(5), time);
        Future<?> creation = threads.submit(() -> slow.create("slow", Map.of()));
        await(reached);
        Future<?> shutdown = threads.submit(slow::close);
        awaitDraining(shutdown);
        proceed.countDown();
        assertThatThrownBy(() -> creation.get(30, TimeUnit.SECONDS)).hasRootCauseInstanceOf(BackendError.Closed.class);

        assertThatThrownBy(() -> shutdown.get(30, TimeUnit.SECONDS))
                .hasRootCauseInstanceOf(RegistryShutdownException.class);
        assertThat(backend.events).isEmpty();

        slow.close();
        assertThat(backend.events).containsExactly("stopped process");
    }

    @Test
    void aRegistryHasOneScopeForItsLifeAndTwoRegistriesNeverShareOne() {
        ResourceScopeProbe sharedProvider = new ResourceScopeProbe();
        BackendRegistry first = BackendRegistry.of(List.of(sharedProvider), Duration.ofSeconds(5), time);
        first.create("probe", Map.of());
        ResourceScope firstScope = sharedProvider.scope;
        first.create("probe", Map.of());
        assertThat(sharedProvider.scope).isSameAs(firstScope);

        BackendRegistry second = BackendRegistry.of(List.of(sharedProvider), Duration.ofSeconds(5), time);
        second.create("probe", Map.of());

        assertThat(sharedProvider.scope).isNotSameAs(firstScope);
    }

    // --- registries own nothing in common ---

    @Test
    void closingOneRegistryDoesNotTouchTheOtherOnesSessions() {
        ControllableBackend otherBackend = new ControllableBackend();
        BackendRegistry other = BackendRegistry.of(List.of(providing(otherBackend)), Duration.ofSeconds(5), time);
        ClusterHandle mine = opened(open);
        ClusterHandle theirs = opened(KestrelBootstrap.openCluster(other, "controllable", Map.of()));

        registry.close();

        assertThat(backend.closes).hasValue(1);
        assertThat(otherBackend.closes).hasValue(0);
        assertThatThrownBy(mine::faults).isInstanceOf(BackendError.Closed.class);
        assertThat(theirs.faults()).isNotNull();
        assertThat(other.isClosed()).isFalse();

        other.close();
        assertThat(otherBackend.closes).hasValue(1);
    }

    // --- what a provider owns outlives sessions and is closed after them, last first ---

    private static final class Resource implements AutoCloseable {
        private final String name;
        private final List<String> events;
        final AtomicInteger failures = new AtomicInteger();

        Resource(String name, List<String> events) {
            this.name = name;
            this.events = events;
        }

        @Override
        public void close() throws java.io.IOException {
            if (failures.getAndUpdate(f -> f > 0 ? f - 1 : 0) > 0) {
                throw new java.io.IOException(name + " would not stop");
            }
            events.add("stopped " + name);
        }
    }

    private BackendRegistry registryOwning(Resource... resources) {
        BackendProvider provider = new BackendProvider() {
            @Override
            public String name() {
                return "owning";
            }

            @Override
            public ClusterBackend create(Map<String, String> config) {
                return backend;
            }

            @Override
            public ClusterBackend create(Map<String, String> config, ResourceScope scope) {
                for (Resource resource : resources) {
                    scope.own(resource);
                }
                return backend;
            }
        };
        return BackendRegistry.of(List.of(provider), Duration.ofSeconds(5), time);
    }

    @Test
    void resourcesAreClosedAfterEverySessionAndTheLastHandedOverFirst() {
        Resource first = new Resource("first", backend.events);
        Resource second = new Resource("second", backend.events);
        BackendRegistry owning = registryOwning(first, second);
        opened(KestrelBootstrap.openCluster(owning, "owning", Map.of()));

        owning.close();

        assertThat(backend.events).containsExactly("closed session-1", "stopped second", "stopped first");
    }

    @Test
    void aResourceThatWillNotStopIsReportedStaysOwnedAndIsRetriedInTheSameOrder() {
        Resource first = new Resource("first", backend.events);
        Resource second = new Resource("second", backend.events);
        second.failures.set(1);
        BackendRegistry owning = registryOwning(first, second);
        owning.create("owning", Map.of());

        assertThatThrownBy(owning::close)
                .isInstanceOf(RegistryShutdownException.class)
                .hasSuppressedException(new java.io.IOException("second would not stop"));
        assertThat(backend.events).containsExactly("stopped first");

        owning.close();
        assertThat(backend.events).containsExactly("stopped first", "stopped second");
    }

    @Test
    void aResourceHandedOverAfterShutdownBeganIsClosedAtOnceAndRefused() {
        Resource late = new Resource("late", backend.events);
        ResourceScopeProbe probe = new ResourceScopeProbe();
        BackendRegistry closing = BackendRegistry.of(List.of(probe), Duration.ofSeconds(5), time);
        closing.create("probe", Map.of());
        closing.close();

        assertThatThrownBy(() -> probe.scope.own(late)).isInstanceOf(BackendError.Closed.class);
        assertThat(backend.events).containsExactly("stopped late");
    }

    /** Keeps the scope it was given, to hand something over after the registry has closed. */
    private final class ResourceScopeProbe implements BackendProvider {
        ResourceScope scope;

        @Override
        public String name() {
            return "probe";
        }

        @Override
        public ClusterBackend create(Map<String, String> config) {
            return backend;
        }

        @Override
        public ClusterBackend create(Map<String, String> config, ResourceScope given) {
            this.scope = given;
            return backend;
        }
    }
}
