// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.junit5;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.opentest4j.AssertionFailedError;
import org.opentest4j.TestAbortedException;
import studio.goodlabs.kafka.kestrel.domain.assertion.AssertionResult;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.outcome.FailureReason;
import studio.goodlabs.kafka.kestrel.domain.outcome.InapplicablePolicy;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioResult;
import studio.goodlabs.kafka.kestrel.domain.outcome.SuitePolicy;
import studio.goodlabs.kafka.kestrel.domain.outcome.UnsupportedStage;
import studio.goodlabs.kafka.kestrel.domain.outcome.VariantSelection;

/**
 * ADR-0008's table, one row at a time, under every combination of policies: whatever the policies say, only a
 * passed scenario returns, and the ones that cannot be skipped are never aborted.
 */
class OutcomeMappingTest {

    private static final ScenarioOutcome PASSED = new ScenarioOutcome.Passed(List.of(AssertionResult.pass("held")));
    private static final ScenarioOutcome FAILED = new ScenarioOutcome.Failed(
            FailureReason.ASSERTION_FAILED,
            List.of(AssertionResult.pass("held"), AssertionResult.fail("did not hold", "saw 2, expected 3")),
            "an assertion failed");
    private static final ScenarioOutcome UNSUPPORTED = new ScenarioOutcome.Unsupported(
            Set.of(new CapabilityId("fault.before-apply")), UnsupportedStage.PREFLIGHT, "no such fault");
    private static final ScenarioOutcome INAPPLICABLE = new ScenarioOutcome.Inapplicable("KIP-848 needs 4.0", List.of());
    private static final ScenarioOutcome INVALID = new ScenarioOutcome.Invalid("the scenario has no assertions");
    private static final ScenarioOutcome INFRASTRUCTURE = new ScenarioOutcome.InfrastructureError("the sidecar exited");
    private static final ScenarioOutcome CANCELLED = new ScenarioOutcome.Cancelled("interrupted");

    private static ScenarioResult result(ScenarioOutcome outcome) {
        return new ScenarioResult(outcome, Optional.empty());
    }

    private static ScenarioResult map(ScenarioOutcome outcome, SuitePolicy unsupported, InapplicablePolicy inapplicable) {
        return OutcomeMapping.map("recovers", result(outcome), unsupported, inapplicable);
    }

    static Stream<Arguments> everyPolicy() {
        return Stream.of(SuitePolicy.values()).flatMap(u -> Stream.of(InapplicablePolicy.values()).map(i -> Arguments.of(u, i)));
    }

    @ParameterizedTest
    @MethodSource("everyPolicy")
    void aPassedScenarioReturnsItsResultUnderAnyPolicy(SuitePolicy unsupported, InapplicablePolicy inapplicable) {
        ScenarioResult passed = result(PASSED);

        assertThat(OutcomeMapping.map("recovers", passed, unsupported, inapplicable)).isSameAs(passed);
    }

    @ParameterizedTest
    @MethodSource("everyPolicy")
    void noOutcomeButPassedEverReturnsAndTheOnesThatCannotBeSkippedNeverAbort(
            SuitePolicy unsupported, InapplicablePolicy inapplicable) {
        for (ScenarioOutcome outcome : List.of(FAILED, INVALID, INFRASTRUCTURE, CANCELLED)) {
            assertThatThrownBy(() -> map(outcome, unsupported, inapplicable))
                    .as("%s under %s and %s", outcome.status(), unsupported, inapplicable)
                    .isNotInstanceOf(TestAbortedException.class);
        }
    }

    @ParameterizedTest
    @MethodSource("everyPolicy")
    void aFailedScenarioFailsWithTheAssertionsAndTheDeadlineReasonAsAnAssertionError(
            SuitePolicy unsupported, InapplicablePolicy inapplicable) {
        assertThatThrownBy(() -> map(FAILED, unsupported, inapplicable))
                .isInstanceOfSatisfying(ScenarioFailedError.class, e -> {
                    assertThat(e).isInstanceOf(AssertionFailedError.class);
                    assertThat(e.result().outcome()).isSameAs(FAILED);
                    assertThat(e.getMessage())
                            .contains("scenario 'recovers'", "ASSERTION_FAILED", "an assertion failed")
                            .contains("FAILED: did not hold (saw 2, expected 3)", "held:   held");
                });
    }

    @Test
    void aScenarioThatRanOutOfTimeSaysSo() {
        ScenarioOutcome deadline = new ScenarioOutcome.Failed(FailureReason.DEADLINE_EXCEEDED, List.of(), "waited 90s");

        assertThatThrownBy(() -> map(deadline, SuitePolicy.UNSUPPORTED_IS_SKIP, InapplicablePolicy.INAPPLICABLE_IS_SKIP))
                .isInstanceOf(ScenarioFailedError.class)
                .hasMessageContainingAll("DEADLINE_EXCEEDED", "waited 90s");
    }

    @Test
    void anUnsupportedScenarioFailsByDefaultNamingTheMissingCapabilitiesAndTheStage() {
        assertThatThrownBy(() -> map(UNSUPPORTED, SuitePolicy.UNSUPPORTED_IS_FAILURE, InapplicablePolicy.INAPPLICABLE_IS_FAILURE))
                .isInstanceOfSatisfying(ScenarioNotVerifiedError.class, e -> {
                    assertThat(e).isInstanceOf(AssertionFailedError.class).isNotInstanceOf(TestAbortedException.class);
                    assertThat(e.result().outcome()).isSameAs(UNSUPPORTED);
                    assertThat(e.getMessage()).contains("unsupported at PREFLIGHT", "fault.before-apply", "no such fault");
                });
    }

    @ParameterizedTest
    @MethodSource("everyPolicy")
    void anUnsupportedScenarioIsAbortedOnlyWhenTheSuiteExplicitlySaysSkip(SuitePolicy unsupported, InapplicablePolicy inapplicable) {
        assertThatThrownBy(() -> map(UNSUPPORTED, unsupported, inapplicable))
                .isInstanceOf(unsupported == SuitePolicy.UNSUPPORTED_IS_SKIP ? TestAbortedException.class : ScenarioNotVerifiedError.class)
                .hasMessageContaining("fault.before-apply");
    }

    @Test
    void anAbortedUnsupportedScenarioSaysItWasNotPassed() {
        assertThatThrownBy(() -> map(UNSUPPORTED, SuitePolicy.UNSUPPORTED_IS_SKIP, InapplicablePolicy.INAPPLICABLE_IS_FAILURE))
                .isInstanceOf(TestAbortedException.class)
                .hasMessageContaining("aborted, not passed");
    }

    @ParameterizedTest
    @MethodSource("everyPolicy")
    void anInapplicableScenarioIsAbortedOnlyWhenItsOwnPolicyIsSkip(SuitePolicy unsupported, InapplicablePolicy inapplicable) {
        assertThatThrownBy(() -> map(INAPPLICABLE, unsupported, inapplicable))
                .isInstanceOf(
                        inapplicable == InapplicablePolicy.INAPPLICABLE_IS_SKIP ? TestAbortedException.class : ScenarioNotVerifiedError.class)
                .hasMessageContainingAll("inapplicable", "KIP-848 needs 4.0");
    }

    @ParameterizedTest
    @MethodSource("everyPolicy")
    void anInvalidScenarioIsNeverSkippable(SuitePolicy unsupported, InapplicablePolicy inapplicable) {
        assertThatThrownBy(() -> map(INVALID, unsupported, inapplicable))
                .isInstanceOfSatisfying(ScenarioNotVerifiedError.class, e -> {
                    assertThat(e.result().outcome()).isSameAs(INVALID);
                    assertThat(e.getMessage()).contains("is invalid", "no assertions");
                });
    }

    @ParameterizedTest
    @MethodSource("everyPolicy")
    void anInfrastructureErrorHasATypeOfItsOwnAndIsNotAnAssertionFailure(SuitePolicy unsupported, InapplicablePolicy inapplicable) {
        assertThatThrownBy(() -> map(INFRASTRUCTURE, unsupported, inapplicable))
                .isInstanceOfSatisfying(ScenarioInfrastructureException.class, e -> {
                    assertThat(e).isNotInstanceOf(AssertionError.class);
                    assertThat(e.result().outcome()).isSameAs(INFRASTRUCTURE);
                    assertThat(e.getMessage()).contains("the sidecar exited");
                });
    }

    @ParameterizedTest
    @MethodSource("everyPolicy")
    void aTypedBackendRefusalThatEndedARunKeepsItsKindInTheInfrastructureErrorAndIsNeverInvalidOrAbortable(
            SuitePolicy unsupported, InapplicablePolicy inapplicable) {
        for (String kind : List.of("NotFound", "AlreadyExists", "InvalidArgument", "ResourceExhausted", "Unresolved", "Unrecognised")) {
            ScenarioOutcome ended = new ScenarioOutcome.InfrastructureError(kind + ": the backend said so");

            assertThatThrownBy(() -> map(ended, unsupported, inapplicable))
                    .as(kind)
                    .isInstanceOfSatisfying(ScenarioInfrastructureException.class, e -> {
                        assertThat(e).isNotInstanceOf(AssertionError.class);
                        assertThat(e.getMessage()).contains(kind + ": the backend said so");
                    });
        }
    }

    @ParameterizedTest
    @MethodSource("everyPolicy")
    void aCancelledRunHasATypeOfItsOwnAndIsNeitherAPassNorAnAbort(SuitePolicy unsupported, InapplicablePolicy inapplicable) {
        assertThatThrownBy(() -> map(CANCELLED, unsupported, inapplicable))
                .isInstanceOfSatisfying(ScenarioCancelledException.class, e -> {
                    assertThat(e).isNotInstanceOf(AssertionError.class);
                    assertThat(e.result().outcome()).isSameAs(CANCELLED);
                });
    }

    @ParameterizedTest
    @MethodSource("everyPolicy")
    void theMappingAgreesWithTheDomainsSuitePolicyForEveryOutcomeSoJavaAndRemoteCallersAreJudgedAlike(
            SuitePolicy unsupported, InapplicablePolicy inapplicable) {
        for (ScenarioOutcome outcome : List.of(PASSED, FAILED, UNSUPPORTED, INAPPLICABLE, INVALID, INFRASTRUCTURE, CANCELLED)) {
            boolean failsBuild = unsupported.failsBuild(outcome, inapplicable);
            if (outcome == PASSED) {
                assertThat(failsBuild).as("a pass never fails the build").isFalse();
                continue;
            }
            assertThatThrownBy(() -> map(outcome, unsupported, inapplicable))
                    .as("%s under %s and %s: aborted exactly when the domain's policy lets the build pass", outcome.status(), unsupported, inapplicable)
                    .isInstanceOf(failsBuild ? Throwable.class : TestAbortedException.class)
                    .satisfies(thrown -> assertThat(thrown instanceof TestAbortedException).isEqualTo(!failsBuild));
        }
    }

    @Test
    void theAnnotationFailsAnUnsupportedAndAnInapplicableScenarioByDefaultLikeTheDomainsDefault() throws Exception {
        assertThat(KestrelTest.class.getMethod("unsupported").getDefaultValue()).isEqualTo(SuitePolicy.UNSUPPORTED_IS_FAILURE);
        assertThat(KestrelTest.class.getMethod("inapplicable").getDefaultValue()).isEqualTo(InapplicablePolicy.INAPPLICABLE_IS_FAILURE);
        assertThat(SuitePolicy.UNSUPPORTED_IS_FAILURE.failsBuild(INAPPLICABLE)).as("the domain's default, asked with no policy").isTrue();
    }

    @Test
    void theSelectedVariantIsInTheMessage() {
        ScenarioResult selected = new ScenarioResult(FAILED, Optional.of(new VariantSelection("kip-848", List.of())));

        assertThatThrownBy(() -> OutcomeMapping.map("recovers", selected, SuitePolicy.UNSUPPORTED_IS_FAILURE, InapplicablePolicy.INAPPLICABLE_IS_FAILURE))
                .hasMessageContaining("(variant kip-848)");
    }
}
