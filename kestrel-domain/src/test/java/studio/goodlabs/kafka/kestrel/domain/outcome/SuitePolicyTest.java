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
}
