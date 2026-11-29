// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.outcome;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import studio.goodlabs.kafka.kestrel.domain.assertion.AssertionResult;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;

class ScenarioOutcomeTest {

    private static final ScenarioOutcome.Unsupported UNSUPPORTED = new ScenarioOutcome.Unsupported(
            Set.of(new CapabilityId("produce.after-apply-disconnect")), UnsupportedStage.PREFLIGHT, "missing");

    @Test
    void onlyPassedHasPassedStatus() {
        List<ScenarioOutcome> notPassed = List.of(
                new ScenarioOutcome.Failed(FailureReason.ASSERTION_FAILED, List.of(), "x"),
                new ScenarioOutcome.Failed(FailureReason.DEADLINE_EXCEEDED, List.of(), "x"),
                UNSUPPORTED,
                new ScenarioOutcome.Cancelled("x"),
                new ScenarioOutcome.InfrastructureError("x"));

        assertThat(notPassed).allSatisfy(outcome -> assertThat(outcome.status()).isNotEqualTo(ReportStatus.PASSED));
        assertThat(new ScenarioOutcome.Passed(List.of()).status()).isEqualTo(ReportStatus.PASSED);
    }

    @Test
    void passedOutcomeRejectsFailedAssertion() {
        assertThatThrownBy(() -> new ScenarioOutcome.Passed(List.of(AssertionResult.fail("no-duplicates", "saw 2"))))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void unsupportedKeepsStageAndMissingCapabilities() {
        assertThat(UNSUPPORTED.stage()).isEqualTo(UnsupportedStage.PREFLIGHT);
        assertThat(UNSUPPORTED.missing()).containsExactly(new CapabilityId("produce.after-apply-disconnect"));
    }
}
