// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.junit5;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.platform.engine.discovery.DiscoverySelectors.selectClass;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ParameterResolutionException;
import org.junit.platform.engine.TestExecutionResult;
import org.junit.platform.testkit.engine.EngineTestKit;
import org.opentest4j.TestAbortedException;
import studio.goodlabs.kafka.kestrel.api.ActorExecutorProvider;
import studio.goodlabs.kafka.kestrel.api.ExecutionTarget;
import studio.goodlabs.kafka.kestrel.api.Kestrel;
import studio.goodlabs.kafka.kestrel.api.OperationBinding;
import studio.goodlabs.kafka.kestrel.api.RunHandle;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProfile;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.outcome.SuitePolicy;

/**
 * The JUnit adapter is a layer over the {@code Kestrel} facade (consolidation design 9, #525 S9): the test receives the real facade,
 * whose default target is the annotation's backend; a run started on it is the facade's, mapped by the same outcome table; and the
 * facade is closed when the test ends, which cancels a run the test left going. The fixtures are run through the engine test kit.
 */
class FacadeLayerTest {

    static final AtomicReference<Kestrel> FIRST = new AtomicReference<>();
    static final AtomicReference<Kestrel> SECOND = new AtomicReference<>();
    static final AtomicReference<ExecutionTarget> TARGET = new AtomicReference<>();
    static final AtomicReference<RunHandle<?>> RUN = new AtomicReference<>();
    static final AtomicReference<List<ActorExecutorProvider.Descriptor>> EXECUTORS = new AtomicReference<>();

    private static Map<String, TestExecutionResult> run(Class<?> fixture) {
        Map<String, TestExecutionResult> ended = new TreeMap<>();
        EngineTestKit.engine("junit-jupiter")
                .selectors(selectClass(fixture))
                .execute()
                .testEvents()
                .executions()
                .finished()
                .list()
                .forEach(e -> ended.put(e.getTestDescriptor().getDisplayName(), e.getTerminationInfo().getExecutionResult()));
        return ended;
    }

    @BeforeEach
    void forgetEarlierRuns() {
        FIRST.set(null);
        SECOND.set(null);
        TARGET.set(null);
        RUN.set(null);
        EXECUTORS.set(null);
        BlockingBackendProvider.reset();
    }

    /** A provider a test names by class: it needs a public no-argument constructor, and offers no executor of its own. */
    public static final class StubExecutorProvider implements ActorExecutorProvider {
        static final Reference REFERENCE = new Reference("stub-executor", "1");

        public StubExecutorProvider() {}

        @Override
        public Descriptor descriptor() {
            return new Descriptor(REFERENCE, "a stub that only names itself", ClientProfile.undeclared());
        }

        @Override
        public OperationBinding create() {
            throw new UnsupportedOperationException("never asked to run");
        }
    }

    /** A provider the extension cannot construct. */
    public static final class NoDefaultConstructor implements ActorExecutorProvider {
        public NoDefaultConstructor(String unused) {}

        @Override
        public Descriptor descriptor() {
            return new Descriptor(new Reference("no-default", "1"), "cannot be constructed", ClientProfile.undeclared());
        }

        @Override
        public OperationBinding create() {
            throw new UnsupportedOperationException("never asked to run");
        }
    }

    @Tag("kestrel-fixture")
    @KestrelTest(backend = "inmemory-stub", options = {"mode=fixture"})
    static class InjectsTheFacade {
        @BeforeEach
        void remember(Kestrel kestrel) {
            FIRST.set(kestrel);
        }

        @Test
        void test(Kestrel kestrel, Scenarios scenarios) {
            SECOND.set(kestrel);
            TARGET.set(scenarios.target());
        }
    }

    @Tag("kestrel-fixture")
    @KestrelTest(backend = "blocking")
    static class LeavesARunGoing {
        @Test
        void test(Kestrel kestrel, Scenarios scenarios) throws InterruptedException {
            RUN.set(kestrel.scenarios().start(Fixtures.unbound(scenarios, Fixtures.needsAFault())));
            org.junit.jupiter.api.Assertions.assertTrue(
                    BlockingBackendProvider.entered().await(30, TimeUnit.SECONDS), "the run never reached the backend");
        }
    }

    @Tag("kestrel-fixture")
    @KestrelTest(backend = "blocking")
    static class StopsWaitingBeforeTheRunEnds {
        @Test
        void test(Scenarios scenarios) {
            ScenarioWaitTimeoutException timeout = assertThrows(
                    ScenarioWaitTimeoutException.class,
                    () -> scenarios.run(Fixtures.unbound(scenarios, Fixtures.needsAFault()), Duration.ofMillis(100)));
            assertThat(timeout).hasMessageContaining("needs-a-fault").hasMessageContaining("a wait, not a run deadline");
        }
    }

    @Tag("kestrel-fixture")
    @KestrelTest(backend = "inmemory-stub", executors = StubExecutorProvider.class)
    static class InstallsAnExecutor {
        @Test
        void test(Kestrel kestrel) {
            EXECUTORS.set(kestrel.scenarios().executors());
        }
    }

    @Tag("kestrel-fixture")
    @KestrelTest(backend = "inmemory-stub", executors = NoDefaultConstructor.class)
    static class InstallsAnExecutorItCannotBuild {
        @Test
        void test(Kestrel kestrel) {}
    }

    @Tag("kestrel-fixture")
    @KestrelTest(backend = "inmemory-stub")
    static class RequiresAResultItAwaitedItself {
        @Test
        void unsupported(Kestrel kestrel, Scenarios scenarios) throws Exception {
            RunHandle.Result<WorkloadObservations> result = kestrel.scenarios().run(Fixtures.unbound(scenarios, Fixtures.needsAFault()), Duration.ofSeconds(30));
            org.junit.jupiter.api.Assertions.assertInstanceOf(ScenarioOutcome.Unsupported.class, result.scenario().outcome());
            scenarios.require(result);
        }
    }

    @Tag("kestrel-fixture")
    @KestrelTest(backend = "inmemory-stub", unsupported = SuitePolicy.UNSUPPORTED_IS_SKIP)
    static class RequiresAnUnsupportedResultUnderASkipPolicy {
        @Test
        void unsupported(Kestrel kestrel, Scenarios scenarios) throws Exception {
            scenarios.require(kestrel.scenarios().run(Fixtures.unbound(scenarios, Fixtures.needsAFault()), Duration.ofSeconds(30)));
        }
    }

    @Test
    void theTestReceivesTheOneFacadeOfItsContextWithTheAnnotationsBackendAsItsDefaultTarget() {
        Map<String, TestExecutionResult> ended = run(InjectsTheFacade.class);

        assertThat(ended.get("test(Kestrel, Scenarios)").getStatus()).isEqualTo(TestExecutionResult.Status.SUCCESSFUL);
        assertThat(FIRST.get()).as("a @BeforeEach and the test method see the same facade").isNotNull().isSameAs(SECOND.get());
        assertThat(SECOND.get().backends()).contains("inmemory-stub");
        assertThat(TARGET.get().backend()).isEqualTo("inmemory-stub");
        assertThat(TARGET.get().options()).containsExactly(Map.entry("mode", "fixture"));
    }

    @Test
    void theFacadeIsClosedWhenTheTestEnds() {
        run(InjectsTheFacade.class);

        assertThat(SECOND.get().isClosed()).isTrue();
    }

    @Test
    void aRunTheTestLeftGoingIsCancelledWhenTheFacadeCloses() {
        Map<String, TestExecutionResult> ended = run(LeavesARunGoing.class);

        assertThat(ended.get("test(Kestrel, Scenarios)").getStatus()).isEqualTo(TestExecutionResult.Status.SUCCESSFUL);
        RunHandle<?> run = RUN.get();
        assertThat(run.state()).as("the facade cancelled it and waited for its cleanup").isEqualTo(RunHandle.State.TERMINAL);
        assertThat(run.outcome()).hasValueSatisfying(result ->
                assertThat(result.scenario().outcome()).as("a run that was stopped is never a pass").isNotInstanceOf(ScenarioOutcome.Passed.class));
    }

    @Test
    void aWaitThatEndsBeforeTheRunDoesIsATimeoutNotAnOutcome() {
        Map<String, TestExecutionResult> ended = run(StopsWaitingBeforeTheRunEnds.class);

        assertThat(ended.get("test(Scenarios)").getStatus()).isEqualTo(TestExecutionResult.Status.SUCCESSFUL);
    }

    @Test
    void anExecutorTheAnnotationNamesIsInstalledAndNothingElseIs() {
        Map<String, TestExecutionResult> ended = run(InstallsAnExecutor.class);

        assertThat(ended.get("test(Kestrel)").getStatus()).isEqualTo(TestExecutionResult.Status.SUCCESSFUL);
        assertThat(EXECUTORS.get()).extracting(ActorExecutorProvider.Descriptor::reference)
                .containsExactly(StubExecutorProvider.REFERENCE);
    }

    @Test
    void anExecutorTheExtensionCannotBuildFailsTheTestSayingWhich() {
        TestExecutionResult result = run(InstallsAnExecutorItCannotBuild.class).get("test(Kestrel)");

        assertThat(result.getStatus()).isEqualTo(TestExecutionResult.Status.FAILED);
        assertThat(result.getThrowable().orElseThrow()).isInstanceOf(ParameterResolutionException.class)
                .hasMessageContaining(NoDefaultConstructor.class.getName())
                .hasMessageContaining("no-argument constructor");
    }

    @Test
    void aResultTheTestAwaitedItselfIsMappedByTheSameTable() {
        TestExecutionResult result = run(RequiresAResultItAwaitedItself.class).get("unsupported(Kestrel, Scenarios)");

        assertThat(result.getStatus()).isEqualTo(TestExecutionResult.Status.FAILED);
        assertThat(result.getThrowable().orElseThrow()).isInstanceOf(ScenarioNotVerifiedError.class)
                .hasMessageContaining("unsupported at PREFLIGHT");
    }

    @Test
    void anUnsupportedResultIsAbortedNeverPassedUnderAnExplicitSkipPolicy() {
        TestExecutionResult result = run(RequiresAnUnsupportedResultUnderASkipPolicy.class).get("unsupported(Kestrel, Scenarios)");

        assertThat(result.getStatus()).isEqualTo(TestExecutionResult.Status.ABORTED);
        assertThat(result.getThrowable().orElseThrow()).isInstanceOf(TestAbortedException.class).hasMessageContaining("aborted, not passed");
    }
}
