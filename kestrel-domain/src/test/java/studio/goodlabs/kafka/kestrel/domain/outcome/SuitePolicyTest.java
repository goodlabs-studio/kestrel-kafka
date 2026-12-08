// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.outcome;

import static org.assertj.core.api.Assertions.assertThat;

import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;

class SuitePolicyTest {

    private static final ScenarioOutcome UNSUPPORTED =
            new ScenarioOutcome.Unsupported(Set.of(new CapabilityId("x")), UnsupportedStage.RUNTIME, "missing x");

    @Test
    void skipPolicyDoesNotFailTheBuildButTheOutcomeStaysUnsupported() {
        // The policy decides only whether the build fails. The outcome keeps its own
        // status, so a skipped scenario is still reported as unsupported, never as passed.
        assertThat(SuitePolicy.UNSUPPORTED_IS_SKIP.failsBuild(UNSUPPORTED)).isFalse();
        assertThat(UNSUPPORTED.status()).isEqualTo(ReportStatus.UNSUPPORTED);
    }

    @Test
    void strictPolicyFailsTheBuildOnUnsupported() {
        assertThat(SuitePolicy.UNSUPPORTED_IS_FAILURE.failsBuild(UNSUPPORTED)).isTrue();
    }

    @Test
    void everythingExceptPassedAndPolicyControlledUnsupportedFailsTheBuild() {
        List<ScenarioOutcome> failing = List.of(
                new ScenarioOutcome.Failed(FailureReason.ASSERTION_FAILED, List.of(), "x"),
                new ScenarioOutcome.Cancelled("x"),
                new ScenarioOutcome.InfrastructureError("x"));

        for (SuitePolicy policy : SuitePolicy.values()) {
            assertThat(failing).allSatisfy(outcome -> assertThat(policy.failsBuild(outcome)).isTrue());
            assertThat(policy.failsBuild(new ScenarioOutcome.Passed(List.of()))).isFalse();
        }
    }

    @Test
    void inapplicableFollowsItsOwnPolicyIndependentlyOfUnsupportedAndStaysVisible() {
        ScenarioOutcome inapplicable = new ScenarioOutcome.Inapplicable("no KIP-848 on 3.6", List.of());

        assertThat(inapplicable.status()).isEqualTo(ReportStatus.INAPPLICABLE);
        assertThat(SuitePolicy.UNSUPPORTED_IS_FAILURE.failsBuild(inapplicable, InapplicablePolicy.INAPPLICABLE_IS_SKIP))
                .isFalse();
        assertThat(SuitePolicy.UNSUPPORTED_IS_SKIP.failsBuild(inapplicable, InapplicablePolicy.INAPPLICABLE_IS_FAILURE))
                .isTrue();
    }

    @Test
    void inapplicableFailsTheBuildByDefaultUnderEveryUnsupportedPolicyAndSkippingIsAnExplicitOptIn() {
        ScenarioOutcome inapplicable = new ScenarioOutcome.Inapplicable("no KIP-848 on 3.6", List.of());

        for (SuitePolicy policy : SuitePolicy.values()) {
            assertThat(policy.failsBuild(inapplicable)).as("no policy given under %s", policy).isTrue();
            assertThat(policy.failsBuild(inapplicable, InapplicablePolicy.INAPPLICABLE_IS_SKIP)).isFalse();
        }
        // Skipping changes the build decision only; the behavioural outcome is the same object and status.
        assertThat(inapplicable.status()).isEqualTo(ReportStatus.INAPPLICABLE);
    }

    @Test
    void invalidAlwaysFailsTheBuildUnderEveryPolicy() {
        ScenarioOutcome invalid = new ScenarioOutcome.Invalid("ambiguous variants");

        assertThat(invalid.status()).isEqualTo(ReportStatus.INVALID);
        for (SuitePolicy policy : SuitePolicy.values()) {
            for (InapplicablePolicy inapplicable : InapplicablePolicy.values()) {
                assertThat(policy.failsBuild(invalid, inapplicable)).isTrue();
            }
        }
    }

    @Test
    void neitherNewOutcomeIsEverAPass() {
        assertThat(new ScenarioOutcome.Inapplicable("x", List.of()).status()).isNotEqualTo(ReportStatus.PASSED);
        assertThat(new ScenarioOutcome.Invalid("x").status()).isNotEqualTo(ReportStatus.PASSED);
    }
}
