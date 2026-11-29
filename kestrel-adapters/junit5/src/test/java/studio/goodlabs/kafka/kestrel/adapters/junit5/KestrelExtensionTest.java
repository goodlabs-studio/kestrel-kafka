// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.junit5;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.platform.engine.discovery.DiscoverySelectors.selectClass;

import java.util.Map;
import java.util.TreeMap;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ParameterResolutionException;
import org.junit.platform.engine.TestExecutionResult;
import org.junit.platform.testkit.engine.EngineTestKit;
import org.opentest4j.AssertionFailedError;
import org.opentest4j.TestAbortedException;

/**
 * The extension through the real JUnit engine: how each outcome is reported by the platform (successful, aborted
 * or failed), and who owns the registry. The mapping itself is {@link OutcomeMappingTest}.
 */
class KestrelExtensionTest {

    /** Each test method of the classes, by name, with how the platform ended it. */
    private static Map<String, TestExecutionResult> run(Class<?>... classes) {
        Map<String, TestExecutionResult> ended = new TreeMap<>();
        EngineTestKit.engine("junit-jupiter")
                .selectors(java.util.Arrays.stream(classes).map(c -> selectClass(c)).toArray(org.junit.platform.engine.DiscoverySelector[]::new))
                .execute()
                .testEvents()
                .executions()
                .finished()
                .list()
                .forEach(e -> ended.put(
                        e.getTestDescriptor().getDisplayName(), e.getTerminationInfo().getExecutionResult()));
        return ended;
    }

    private static Throwable thrown(TestExecutionResult result) {
        return result.getThrowable().orElse(null);
    }

    @BeforeEach
    void forgetEarlierRuns() {
        CountingBackendProvider.reset();
    }

    @Test
    void anUnsupportedAndAnInvalidScenarioBothFailTheTestByDefault() {
        Map<String, TestExecutionResult> ended = run(Fixtures.DefaultPolicies.class);

        assertThat(ended).hasSize(2);
        TestExecutionResult unsupported = ended.get("unsupported(Scenarios)");
        assertThat(unsupported.getStatus()).isEqualTo(TestExecutionResult.Status.FAILED);
        assertThat(thrown(unsupported)).isInstanceOf(ScenarioNotVerifiedError.class).hasMessageContaining("unsupported at PREFLIGHT");
        TestExecutionResult invalid = ended.get("invalid(Scenarios)");
        assertThat(invalid.getStatus()).isEqualTo(TestExecutionResult.Status.FAILED);
        assertThat(thrown(invalid)).isInstanceOf(ScenarioNotVerifiedError.class).hasMessageContaining("is invalid");
    }

    @Test
    void theSkipPoliciesAbortAnUnsupportedScenarioButNeverAnInvalidOne() {
        Map<String, TestExecutionResult> ended = run(Fixtures.EverythingSkippableIsSkipped.class);

        TestExecutionResult unsupported = ended.get("unsupported(Scenarios)");
        assertThat(unsupported.getStatus()).as("aborted is reported distinctly from passed").isEqualTo(TestExecutionResult.Status.ABORTED);
        assertThat(thrown(unsupported)).isInstanceOf(TestAbortedException.class);
        TestExecutionResult invalid = ended.get("invalid(Scenarios)");
        assertThat(invalid.getStatus()).isEqualTo(TestExecutionResult.Status.FAILED);
        assertThat(thrown(invalid)).isInstanceOf(ScenarioNotVerifiedError.class);
    }

    @Test
    void anAnnotationOnAMethodOverridesTheOneOnTheClass() {
        Map<String, TestExecutionResult> ended = run(Fixtures.AMethodOverridesTheClass.class);

        assertThat(ended.get("skipsHere(Scenarios)").getStatus()).isEqualTo(TestExecutionResult.Status.ABORTED);
        assertThat(ended.get("failsHere(Scenarios)").getStatus()).isEqualTo(TestExecutionResult.Status.FAILED);
    }

    @Test
    void nothingThatRanOnABackendThatCannotHonourTheScenarioEverPasses() {
        for (Class<?> fixture : new Class<?>[] {Fixtures.DefaultPolicies.class, Fixtures.EverythingSkippableIsSkipped.class}) {
            assertThat(run(fixture).values())
                    .as(fixture.getSimpleName())
                    .noneMatch(r -> r.getStatus() == TestExecutionResult.Status.SUCCESSFUL);
        }
    }

    @Test
    void usingTheParameterWithoutAnnotationSaysWhatIsMissing() {
        TestExecutionResult result = run(Fixtures.NoAnnotation.class).get("test(Scenarios)");

        assertThat(result.getStatus()).isEqualTo(TestExecutionResult.Status.FAILED);
        assertThat(thrown(result)).isInstanceOf(ParameterResolutionException.class).hasMessageContaining("@Kestrel(backend");
    }

    @Test
    void anUnknownBackendFailsListingTheOnesThereAre() {
        TestExecutionResult result = run(Fixtures.UnknownBackend.class).get("test(Scenarios)");

        assertThat(result.getStatus()).isEqualTo(TestExecutionResult.Status.FAILED);
        assertThat(thrown(result)).isNotInstanceOf(TestAbortedException.class).isNotInstanceOf(AssertionFailedError.class)
                .hasMessageContaining("no backend named 'no-such-backend'").hasMessageContaining("inmemory-stub");
    }

    @Test
    void aMalformedOptionFailsBeforeAnythingRuns() {
        TestExecutionResult result = run(Fixtures.MalformedOption.class).get("test(Scenarios)");

        assertThat(result.getStatus()).isEqualTo(TestExecutionResult.Status.FAILED);
        assertThat(thrown(result)).isInstanceOf(ParameterResolutionException.class).hasMessageContaining("not-a-pair");
    }

    @Test
    void oneRegistryServesTheWholeRunAndIsClosedWhenItEnds() {
        Map<String, TestExecutionResult> ended = run(Fixtures.FirstOnTheCountingBackend.class, Fixtures.SecondOnTheCountingBackend.class);

        assertThat(ended).hasSize(3).allSatisfy((name, result) ->
                assertThat(result.getStatus()).as(name).isEqualTo(TestExecutionResult.Status.SUCCESSFUL));
        assertThat(CountingBackendProvider.REGISTRIES).as("registries created for two classes and three tests").hasValue(1);
        assertThat(CountingBackendProvider.CLOSED).as("what the registry owned was closed at the end of the run").hasValue(1);
    }
}
