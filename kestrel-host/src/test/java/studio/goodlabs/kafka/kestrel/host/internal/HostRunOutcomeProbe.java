// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import java.util.List;
import java.util.Optional;
import studio.goodlabs.kafka.kestrel.domain.assertion.AssertionResult;
import studio.goodlabs.kafka.kestrel.domain.outcome.FailureReason;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioResult;

/** Tests actual host arbitration without requiring generated gRPC bindings. */
public final class HostRunOutcomeProbe {
    private HostRunOutcomeProbe() {}

    public static void main(String[] args) {
        var passed = new ScenarioOutcome.Passed(List.of(AssertionResult.pass("witness")));
        var failed = new ScenarioOutcome.Failed(FailureReason.ASSERTION_FAILED,
                List.of(AssertionResult.fail("witness", "missing")), "prior failure");
        for (ScenarioOutcome verdict : List.of(passed, failed)) {
            var original = new ScenarioResult(verdict, Optional.empty());
            require(HostRunOutcome.atCommit(original, false) == original, "no cancellation changed verdict");
            var result = HostRunOutcome.atCommit(original, true);
            require(result.outcome() instanceof ScenarioOutcome.Cancelled, "cancelled before commit produced verdict");
            var cancellation = (ScenarioOutcome.Cancelled) result.outcome();
            var diagnostics = verdict instanceof ScenarioOutcome.Passed p ? p.assertions() : ((ScenarioOutcome.Failed) verdict).assertions();
            require(cancellation.assertions().equals(diagnostics), "lost assertions");
        }
        for (ScenarioOutcome outcome : List.of(new ScenarioOutcome.InfrastructureError("cleanup failed"),
                new ScenarioOutcome.Invalid("bad definition"), new ScenarioOutcome.Cancelled("already cancelled"))) {
            var result = new ScenarioResult(outcome, Optional.empty());
            require(HostRunOutcome.atCommit(result, true) == result, "cancel masked " + outcome);
        }
        System.out.println("PASS host terminal arbitration retains diagnostics and infrastructure failure");
    }

    private static void require(boolean condition, String detail) {
        if (!condition) throw new AssertionError(detail);
    }
}
